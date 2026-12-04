using Spiceport.Core;
using Spiceport.Datastore;

namespace Spiceport.Datastore.Tests;

/// <summary>
/// Datastore-level conformance for the relationship-counter primitive on the reference datastore:
/// register / read-filter / count / overwrite-conflict / delete, MVCC snapshot isolation, and that the
/// count tracks live matches across writes and deletes.
/// </summary>
public class ReferenceDatastoreCounterTests
{
    private static Relationship Rel(string resType, string resId, string relation, string subType, string subId, string subRel = CoreConstants.Ellipsis) =>
        Relationship.Create(
            new ObjectAndRelation(resType, resId, relation),
            new ObjectAndRelation(subType, subId, subRel));

    private static RelationshipsFilter DocViewerFilter() =>
        new() { OptionalResourceType = "document", OptionalResourceRelation = "viewer" };

    [Fact]
    public async Task WriteCounter_ThenReadFilter_RoundTrips()
    {
        var ds = new ReferenceDatastore();
        var filter = new RelationshipsFilter
        {
            OptionalResourceType = "document",
            OptionalResourceIds = ["doc1"],
            OptionalResourceRelation = "viewer",
            OptionalSubjectsSelectors = [new SubjectsSelector(OptionalSubjectType: "user")],
        };

        var rev = await ds.ReadWriteTx(tx => tx.WriteCounter("c", filter), cancellationToken: TestContext.Current.CancellationToken);

        var read = await ds.SnapshotReader(rev).ReadCounterFilter("c", TestContext.Current.CancellationToken);
        Assert.NotNull(read);
        Assert.Equal("document", read!.OptionalResourceType);
        Assert.Equal("doc1", read.OptionalResourceIds!.Single());
        Assert.Equal("viewer", read.OptionalResourceRelation);
        Assert.Equal("user", read.OptionalSubjectsSelectors!.Single().OptionalSubjectType);
    }

    [Fact]
    public async Task ReadCounterFilter_UnknownName_ReturnsNull()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        Assert.Null(await ds.SnapshotReader(head.Revision).ReadCounterFilter("nope", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task CountRelationships_MatchesFilter()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(tx => tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc3", "editor", "user", "carol"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);
        var rev = await ds.ReadWriteTx(tx => tx.WriteCounter("viewers", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2UL, await ds.SnapshotReader(rev).CountRelationships("viewers", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task CountRelationships_UnknownName_Throws()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        await Assert.ThrowsAsync<CounterNotRegisteredException>(
            () => ds.SnapshotReader(head.Revision).CountRelationships("nope", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task WriteCounter_Twice_Throws()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);

        var ex = await Assert.ThrowsAsync<CounterAlreadyRegisteredException>(
            () => ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal("c", ex.CounterName);
    }

    [Fact]
    public async Task WriteCounter_TwiceWithinSameTx_Throws()
    {
        var ds = new ReferenceDatastore();
        await Assert.ThrowsAsync<CounterAlreadyRegisteredException>(() => ds.ReadWriteTx(async tx =>
        {
            await tx.WriteCounter("c", DocViewerFilter());
            await tx.WriteCounter("c", DocViewerFilter());
        }, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task DeleteCounter_ThenCount_Throws()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);
        var rev = await ds.ReadWriteTx(tx => tx.DeleteCounter("c"), cancellationToken: TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<CounterNotRegisteredException>(
            () => ds.SnapshotReader(rev).CountRelationships("c", TestContext.Current.CancellationToken));
        Assert.Null(await ds.SnapshotReader(rev).ReadCounterFilter("c", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task DeleteCounter_UnknownName_Throws()
    {
        var ds = new ReferenceDatastore();
        var ex = await Assert.ThrowsAsync<CounterNotRegisteredException>(
            () => ds.ReadWriteTx(tx => tx.DeleteCounter("nope"), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal("nope", ex.CounterName);
    }

    [Fact]
    public async Task DeleteThenReRegister_Succeeds()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);
        await ds.ReadWriteTx(tx => tx.DeleteCounter("c"), cancellationToken: TestContext.Current.CancellationToken);
        var rev = await ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);

        Assert.NotNull(await ds.SnapshotReader(rev).ReadCounterFilter("c", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Count_IsSnapshotIsolated_AcrossWritesAndDeletes()
    {
        var ds = new ReferenceDatastore();

        await ds.ReadWriteTx(tx => tx.WriteRelationships(
            [new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);
        var revRegistered = await ds.ReadWriteTx(tx => tx.WriteCounter("viewers", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);

        // A matching write increases the count at the newer snapshot only.
        var revAfterMatch = await ds.ReadWriteTx(tx => tx.WriteRelationships(
            [new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        // A non-matching write does not change the count.
        var revAfterNonMatch = await ds.ReadWriteTx(tx => tx.WriteRelationships(
            [new RelationshipUpdate(Rel("document", "doc3", "editor", "user", "carol"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        // A matching delete decreases the count at the newest snapshot.
        var revAfterDelete = await ds.ReadWriteTx(tx => tx.WriteRelationships(
            [new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Delete)]), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(1UL, await ds.SnapshotReader(revRegistered).CountRelationships("viewers", TestContext.Current.CancellationToken));
        Assert.Equal(2UL, await ds.SnapshotReader(revAfterMatch).CountRelationships("viewers", TestContext.Current.CancellationToken));
        Assert.Equal(2UL, await ds.SnapshotReader(revAfterNonMatch).CountRelationships("viewers", TestContext.Current.CancellationToken));
        Assert.Equal(1UL, await ds.SnapshotReader(revAfterDelete).CountRelationships("viewers", TestContext.Current.CancellationToken));

        // The original snapshot is unchanged by all later writes.
        Assert.Equal(1UL, await ds.SnapshotReader(revRegistered).CountRelationships("viewers", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Counter_VisiblePerSnapshot_TombstonedAfterUnregister()
    {
        var ds = new ReferenceDatastore();
        var revBefore = (await ds.HeadRevision(TestContext.Current.CancellationToken)).Revision;
        var revRegistered = await ds.ReadWriteTx(tx => tx.WriteCounter("c", DocViewerFilter()), cancellationToken: TestContext.Current.CancellationToken);
        var revUnregistered = await ds.ReadWriteTx(tx => tx.DeleteCounter("c"), cancellationToken: TestContext.Current.CancellationToken);

        // Not visible before registration.
        Assert.Null(await ds.SnapshotReader(revBefore).ReadCounterFilter("c", TestContext.Current.CancellationToken));
        // Visible at and after registration, before unregister.
        Assert.NotNull(await ds.SnapshotReader(revRegistered).ReadCounterFilter("c", TestContext.Current.CancellationToken));
        // Tombstoned after unregister.
        Assert.Null(await ds.SnapshotReader(revUnregistered).ReadCounterFilter("c", TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task LookupCounters_ReturnsLiveCounters()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(async tx =>
        {
            await tx.WriteCounter("a", DocViewerFilter());
            await tx.WriteCounter("b", DocViewerFilter());
        }, cancellationToken: TestContext.Current.CancellationToken);
        var rev = await ds.ReadWriteTx(tx => tx.DeleteCounter("a"), cancellationToken: TestContext.Current.CancellationToken);

        var names = new List<string>();
        await foreach (var c in ds.SnapshotReader(rev).LookupCounters(TestContext.Current.CancellationToken))
            names.Add(c.Name);

        Assert.Equal(["b"], names);
    }
}
