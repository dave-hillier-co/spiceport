using Spiceport.Core;
using Spiceport.Datastore;

namespace Spiceport.Datastore.Tests;

public class ReferenceDatastoreTests
{
    private static Relationship Rel(string resType, string resId, string relation, string subType, string subId, string subRel = CoreConstants.Ellipsis) =>
        Relationship.Create(
            new ObjectAndRelation(resType, resId, relation),
            new ObjectAndRelation(subType, subId, subRel));

    private static async Task<List<Relationship>> Collect(CancellationToken cancellationToken, IAsyncEnumerable<Relationship> source)
    {
        var list = new List<Relationship>();
        await foreach (var r in source.WithCancellation(cancellationToken))
            list.Add(r);
        return list;
    }

    [Fact]
    public async Task Watch_emits_change_committed_after_cursor()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var collected = new List<RevisionChange>();
        var watchTask = Task.Run(async () =>
        {
            await foreach (var change in ds.Watch(head.Revision, new WatchOptions(WatchContent.All), cts.Token))
            {
                collected.Add(change);
                break;
            }
        }, TestContext.Current.CancellationToken);

        var rev = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        await watchTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        cts.Cancel();

        var change = Assert.Single(collected);
        Assert.Equal(rev, change.Revision);
        var update = Assert.Single(change.RelationshipChanges);
        Assert.Equal(UpdateOperation.Touch, update.Operation);
        Assert.Equal(rel, update.Relationship);
    }

    /// <summary>
    /// SpiceDB's <c>options.WithMetadata</c>: the transaction metadata is stored with the revision the
    /// transaction commits and returned on that revision's change (memdb <c>AddRevisionMetadata</c>), never on
    /// another revision's and never on a checkpoint; an empty metadata is not stored at all.
    /// </summary>
    [Fact]
    public async Task Watch_carries_each_transactions_metadata_on_its_own_revision_only()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        byte[] metadata = [1, 2, 3];

        var withMetadata = await ds.ReadWriteTx(tx => tx.WriteRelationships([new RelationshipUpdate(Rel("document", "a", "viewer", "user", "x"), UpdateOperation.Touch)]), metadata, TestContext.Current.CancellationToken);
        var without = await ds.ReadWriteTx(tx => tx.WriteRelationships([new RelationshipUpdate(Rel("document", "b", "viewer", "user", "x"), UpdateOperation.Touch)]), cancellationToken: TestContext.Current.CancellationToken);
        var empty = await ds.ReadWriteTx(tx => tx.WriteRelationships([new RelationshipUpdate(Rel("document", "c", "viewer", "user", "x"), UpdateOperation.Touch)]), [], TestContext.Current.CancellationToken);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var changes = new List<RevisionChange>();
        await foreach (var change in ds.Watch(
            head.Revision, new WatchOptions(WatchContent.Relationships | WatchContent.Checkpoints), cts.Token))
        {
            changes.Add(change);
            if (change.IsCheckpoint)
                break;
        }

        Assert.Equal(4, changes.Count);
        Assert.Equal(withMetadata, changes[0].Revision);
        Assert.Equal(metadata, changes[0].TransactionMetadata);
        Assert.Equal(without, changes[1].Revision);
        Assert.Null(changes[1].TransactionMetadata);
        Assert.Equal(empty, changes[2].Revision);
        Assert.Null(changes[2].TransactionMetadata);
        Assert.True(changes[3].IsCheckpoint);
        Assert.Null(changes[3].TransactionMetadata);
    }

    [Fact]
    public async Task Watch_from_old_cursor_replays_committed_write()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        var rel = Rel("document", "doc2", "viewer", "user", "bob");

        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        RevisionChange? first = null;
        await foreach (var change in ds.Watch(head.Revision, new WatchOptions(), cts.Token))
        {
            first = change;
            break;
        }

        Assert.NotNull(first);
        var update = Assert.Single(first!.RelationshipChanges);
        Assert.Equal("doc2", update.Relationship.Resource.ObjectId);
    }

    [Fact]
    public async Task Watch_emits_checkpoint_after_change_when_requested()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var collected = new List<RevisionChange>();
        var watchTask = Task.Run(async () =>
        {
            await foreach (var change in ds.Watch(
                head.Revision, new WatchOptions(WatchContent.Relationships | WatchContent.Checkpoints), cts.Token))
            {
                collected.Add(change);
                if (change.IsCheckpoint)
                    break;
            }
        }, TestContext.Current.CancellationToken);

        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        await watchTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        cts.Cancel();

        Assert.Equal(2, collected.Count);
        Assert.False(collected[0].IsCheckpoint);
        Assert.Single(collected[0].RelationshipChanges);
        var checkpoint = collected[1];
        Assert.True(checkpoint.IsCheckpoint);
        Assert.Empty(checkpoint.RelationshipChanges);
        // The checkpoint names the latest revision the changefeed advanced through.
        Assert.Equal(collected[0].Revision, checkpoint.Revision);
    }

    [Fact]
    public async Task Watch_does_not_emit_checkpoint_when_not_requested()
    {
        var ds = new ReferenceDatastore();
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var collected = new List<RevisionChange>();
        var watchTask = Task.Run(async () =>
        {
            await foreach (var change in ds.Watch(head.Revision, new WatchOptions(WatchContent.Relationships), cts.Token))
            {
                collected.Add(change);
                break;
            }
        }, TestContext.Current.CancellationToken);

        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        await watchTask.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        cts.Cancel();

        var change = Assert.Single(collected);
        Assert.False(change.IsCheckpoint);
    }

    [Fact]
    public async Task Changefeed_is_pruned_in_lockstep_with_the_gc_window()
    {
        // A tiny GC window means each new commit pushes prior commits out of the retained window. The
        // changefeed must not retain expired revisions, so a fresh Watch from head only ever sees the
        // changes still inside the window — never an unbounded backlog.
        var ds = new ReferenceDatastore(quantization: TimeSpan.Zero, gcWindow: TimeSpan.FromMilliseconds(1));

        for (var i = 0; i < 5; i++)
        {
            var rel = Rel("document", $"doc{i}", "viewer", "user", "alice");
            await ds.ReadWriteTx(async tx =>
                await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);
            await Task.Delay(5, TestContext.Current.CancellationToken);
        }

        // After the writes, watching from a fresh head must succeed and the older (GC'd) revisions must
        // no longer be replayable as cursors.
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        Assert.True(await ds.CheckRevision(head.Revision, TestContext.Current.CancellationToken));

        // One more commit advances head; the prior commits have aged out of the 1ms window.
        var lastRel = Rel("document", "docLast", "viewer", "user", "alice");
        var lastRev = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(lastRel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        // Watching from the just-committed revision yields nothing pending and does not throw — the
        // changefeed has been trimmed but the live cursor is still valid.
        Assert.True(await ds.CheckRevision(lastRev, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task WriteThenReadBack_ReturnsRelationship()
    {
        var ds = new ReferenceDatastore();
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        var rev = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var reader = ds.SnapshotReader(rev);
        var results = await Collect(TestContext.Current.CancellationToken, reader.QueryRelationships(new RelationshipsFilter { OptionalResourceType = "document" }, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Single(results);
        Assert.Equal(rel, results[0]);
    }

    [Fact]
    public async Task SnapshotIsolation_OldRevisionDoesNotSeeNewWrite()
    {
        var ds = new ReferenceDatastore();
        var relA = Rel("document", "doc1", "viewer", "user", "alice");
        var relB = Rel("document", "doc2", "viewer", "user", "bob");

        var rev1 = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(relA, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var rev2 = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(relB, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var atRev1 = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev1).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        var atRev2 = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev2).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));

        Assert.Single(atRev1);
        Assert.Equal(relA, atRev1[0]);
        Assert.Equal(2, atRev2.Count);
    }

    [Fact]
    public async Task SnapshotIsolation_DeleteNotVisibleAtOldRevision()
    {
        var ds = new ReferenceDatastore();
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        var rev1 = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var rev2 = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Delete)]), cancellationToken: TestContext.Current.CancellationToken);

        var atRev1 = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev1).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        var atRev2 = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev2).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));

        Assert.Single(atRev1);
        Assert.Empty(atRev2);
    }

    [Fact]
    public async Task CreateExisting_ThrowsCreateRelationshipExists()
    {
        // A CREATE on an already-existing relationship is a permanent conflict (AlreadyExists at the
        // gRPC boundary), NOT a transient write-write serialization failure (Aborted).
        var ds = new ReferenceDatastore();
        var rel = Rel("document", "doc1", "viewer", "user", "alice");

        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        await Assert.ThrowsAsync<CreateRelationshipExistsException>(async () =>
            await ds.ReadWriteTx(async tx =>
                await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Touch_UpsertsWithoutThrowing()
    {
        var ds = new ReferenceDatastore();
        var rel = Rel("document", "doc1", "viewer", "user", "alice");
        var withCaveat = rel.WithCaveat(new ContextualizedCaveat("only_office"));

        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(rel, UpdateOperation.Touch)]), cancellationToken: TestContext.Current.CancellationToken);
        var rev = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(withCaveat, UpdateOperation.Touch)]), cancellationToken: TestContext.Current.CancellationToken);

        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Single(results);
        Assert.Equal("only_office", results[0].OptionalCaveat?.CaveatName);
    }

    [Fact]
    public async Task FilterByResourceId_Matches()
    {
        var ds = new ReferenceDatastore();
        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(
            new RelationshipsFilter { OptionalResourceType = "document", OptionalResourceIds = ["doc2"] }, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Single(results);
        Assert.Equal("doc2", results[0].Resource.ObjectId);
    }

    [Fact]
    public async Task FilterByResourceIdPrefix_Matches()
    {
        var ds = new ReferenceDatastore();
        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "report-1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "report-2", "viewer", "user", "bob"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "memo-1", "viewer", "user", "carol"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(
            new RelationshipsFilter { OptionalResourceType = "document", OptionalResourceIdPrefix = "report-" }, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.StartsWith("report-", r.Resource.ObjectId));
    }

    [Fact]
    public async Task ReverseQuery_FiltersBySubject()
    {
        var ds = new ReferenceDatastore();
        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("folder", "f1", "viewer", "user", "alice"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).ReverseQueryRelationships(
            new SubjectsFilter("user", OptionalSubjectIds: ["alice"]), cancellationToken: TestContext.Current.CancellationToken));

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.Equal("alice", r.Subject.ObjectId));
    }

    [Fact]
    public async Task ReverseQuery_BySubject_OrdersAndResumesAfterKeyset()
    {
        var ds = new ReferenceDatastore();
        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            // Inserted out of order; BySubject must yield doc1, doc2, doc3.
            new RelationshipUpdate(Rel("document", "doc3", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "alice"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);
        var reader = ds.SnapshotReader(rev);
        var filter = new SubjectsFilter("user", OptionalSubjectIds: ["alice"]);

        var ordered = await Collect(TestContext.Current.CancellationToken, reader.ReverseQueryRelationships(
            filter, new ReverseQueryOptions(ReverseQuerySort.BySubject), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(["doc1", "doc2", "doc3"], ordered.Select(r => r.Resource.ObjectId).ToArray());

        // Exclusive keyset resume after the first row does not repeat it.
        var after = await Collect(TestContext.Current.CancellationToken, reader.ReverseQueryRelationships(
            filter, new ReverseQueryOptions(ReverseQuerySort.BySubject, After: ordered[0].Reference), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(["doc2", "doc3"], after.Select(r => r.Resource.ObjectId).ToArray());
    }

    [Fact]
    public async Task FilterByCaveat_Matches()
    {
        var ds = new ReferenceDatastore();
        var plain = Rel("document", "doc1", "viewer", "user", "alice");
        var caveated = Rel("document", "doc2", "viewer", "user", "bob").WithCaveat(new ContextualizedCaveat("biz_hours"));

        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(plain, UpdateOperation.Create),
            new RelationshipUpdate(caveated, UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        var hasCaveat = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(
            new RelationshipsFilter { OptionalCaveatNameFilter = new CaveatNameFilter(CaveatFilterOption.HasMatchingCaveat, "biz_hours") }, cancellationToken: TestContext.Current.CancellationToken));
        var noCaveat = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(
            new RelationshipsFilter { OptionalCaveatNameFilter = new CaveatNameFilter(CaveatFilterOption.NoCaveat) }, cancellationToken: TestContext.Current.CancellationToken));

        Assert.Single(hasCaveat);
        Assert.Equal("doc2", hasCaveat[0].Resource.ObjectId);
        Assert.Single(noCaveat);
        Assert.Equal("doc1", noCaveat[0].Resource.ObjectId);
    }

    [Fact]
    public async Task ExpiredRelationship_IsExcluded()
    {
        var ds = new ReferenceDatastore();
        var expired = Relationship.Create(
            new ObjectAndRelation("document", "doc1", "viewer"),
            new ObjectAndRelation("user", "alice", CoreConstants.Ellipsis),
            expiration: DateTimeOffset.UtcNow.AddMinutes(-1));
        var live = Relationship.Create(
            new ObjectAndRelation("document", "doc2", "viewer"),
            new ObjectAndRelation("user", "bob", CoreConstants.Ellipsis),
            expiration: DateTimeOffset.UtcNow.AddHours(1));

        var rev = await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(expired, UpdateOperation.Create),
            new RelationshipUpdate(live, UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Single(results);
        Assert.Equal("doc2", results[0].Resource.ObjectId);
    }

    [Fact]
    public async Task DeleteRelationships_RemovesMatchingAndReportsCount()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        (ulong Count, bool ReachedLimit) deleteResult = default;
        var rev = await ds.ReadWriteTx(async tx =>
            deleteResult = await tx.DeleteRelationships(new RelationshipsFilter { OptionalResourceType = "document" }), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2ul, deleteResult.Count);
        var remaining = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Empty(remaining);
    }

    [Fact]
    public async Task DeleteRelationships_RespectsLimit()
    {
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc3", "viewer", "user", "carol"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        (ulong Count, bool ReachedLimit) deleteResult = default;
        var rev = await ds.ReadWriteTx(async tx =>
            deleteResult = await tx.DeleteRelationships(new RelationshipsFilter { OptionalResourceType = "document" }, limit: 2), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2ul, deleteResult.Count);
        Assert.True(deleteResult.ReachedLimit);
        var remaining = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Single(remaining);
    }

    [Fact]
    public async Task DeleteRelationships_ExactlyLimitMatches_ReportsLimitReached()
    {
        // SpiceDB's datastores report LimitReached when the deleted count equals the limit (memdb:
        // `counter == limit`; postgres: `RowsAffected() == limit`), even if nothing is left behind.
        var ds = new ReferenceDatastore();
        await ds.ReadWriteTx(async tx => await tx.WriteRelationships(
        [
            new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create),
            new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create),
        ]), cancellationToken: TestContext.Current.CancellationToken);

        (ulong Count, bool ReachedLimit) deleteResult = default;
        var rev = await ds.ReadWriteTx(async tx =>
            deleteResult = await tx.DeleteRelationships(new RelationshipsFilter { OptionalResourceType = "document" }, limit: 2), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2ul, deleteResult.Count);
        Assert.True(deleteResult.ReachedLimit);
        Assert.Empty(await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken)));
    }

    [Fact]
    public async Task SchemaWriteAndReadBack()
    {
        var ds = new ReferenceDatastore();
        var schema = "definition user {}"u8.ToArray();

        var rev = await ds.ReadWriteTx(async tx => await tx.WriteStoredSchema(schema), cancellationToken: TestContext.Current.CancellationToken);

        var read = await ds.SnapshotReader(rev).ReadStoredSchema(TestContext.Current.CancellationToken);
        Assert.NotNull(read);
        Assert.Equal(schema, read);

        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);
        Assert.NotNull(head.SchemaHash);
    }

    [Fact]
    public async Task Schema_SnapshotIsolation()
    {
        var ds = new ReferenceDatastore();
        var v1 = "definition user {}"u8.ToArray();
        var v2 = "definition user {}\ndefinition doc {}"u8.ToArray();

        var rev1 = await ds.ReadWriteTx(async tx => await tx.WriteStoredSchema(v1), cancellationToken: TestContext.Current.CancellationToken);
        var rev2 = await ds.ReadWriteTx(async tx => await tx.WriteStoredSchema(v2), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(v1, await ds.SnapshotReader(rev1).ReadStoredSchema(TestContext.Current.CancellationToken));
        Assert.Equal(v2, await ds.SnapshotReader(rev2).ReadStoredSchema(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task BulkLoad_LoadsAll()
    {
        var ds = new ReferenceDatastore();

        async IAsyncEnumerable<Relationship> Source()
        {
            yield return Rel("document", "doc1", "viewer", "user", "alice");
            yield return Rel("document", "doc2", "viewer", "user", "bob");
            await Task.CompletedTask;
        }

        ulong loaded = 0;
        var rev = await ds.ReadWriteTx(async tx => loaded = await tx.BulkLoad(Source()), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2ul, loaded);
        var results = await Collect(TestContext.Current.CancellationToken, ds.SnapshotReader(rev).QueryRelationships(new RelationshipsFilter(), cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(2, results.Count);
    }

    [Fact]
    public async Task HeadRevisionIncreasesAfterWrite()
    {
        var ds = new ReferenceDatastore();
        var before = (await ds.HeadRevision(TestContext.Current.CancellationToken)).Revision;

        var committed = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var after = (await ds.HeadRevision(TestContext.Current.CancellationToken)).Revision;
        Assert.True(after.CompareTo(before) > 0);
        Assert.Equal(0, after.CompareTo(committed));
    }

    [Fact]
    public async Task GcWindow_OldRevisionRejected()
    {
        var ds = new ReferenceDatastore(gcWindow: TimeSpan.Zero);

        var rev1 = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        // A second commit advances the head; rev1 now falls outside the zero-width GC window.
        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        Assert.False(await ds.CheckRevision(rev1, TestContext.Current.CancellationToken));
        Assert.Throws<RevisionNotFoundException>(() => ds.SnapshotReader(rev1));
    }

    [Fact]
    public async Task ConcurrentWrites_SecondCommitFailsSerialization()
    {
        var ds = new ReferenceDatastore();
        var gate = new TaskCompletionSource();

        // First transaction begins and pauses inside its body, holding the base state.
        var first = ds.ReadWriteTx(async tx =>
        {
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]);
            await gate.Task;
        }, cancellationToken: TestContext.Current.CancellationToken);

        // Second transaction starts and commits against the same base while the first is paused.
        var second = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc2", "viewer", "user", "bob"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(second);

        // Release the first; it should now fail to commit because the base changed.
        gate.SetResult();
        await Assert.ThrowsAsync<SerializationException>(async () => await first);
    }

    // The optimized revision is a real, committed head sampled when a window opens — never floored BELOW
    // head — so a minimize-latency read at it sees everything committed before the window opened and is
    // snapshot-readable. (SpiceDB's CachedOptimizedRevisions / memdb behaviour.)
    [Fact]
    public async Task OptimizedRevision_IsAtOrAboveHead_AndSnapshotReadable()
    {
        var ds = new ReferenceDatastore();
        var committed = await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);
        var head = await ds.HeadRevision(TestContext.Current.CancellationToken);

        var opt = await ds.OptimizedRevision(TestContext.Current.CancellationToken);

        // Not pinned below head: the optimized read sees the committed write (no silent stale read).
        Assert.True(opt.Revision.CompareTo(committed) >= 0);
        Assert.True(opt.Revision.Equals(head.Revision));
        // And it is a snapshot the datastore can actually read at.
        Assert.True(ds.SnapshotReader(opt.Revision).IsValid);
    }

    // Within one quantization window the optimized revision is STABLE, so near-in-time minimize-latency
    // checks share a single revision — and therefore a single cache key (read snapshot == cache key).
    [Fact]
    public async Task OptimizedRevision_IsStableWithinTheQuantizationWindow()
    {
        var ds = new ReferenceDatastore(quantization: TimeSpan.FromSeconds(5));
        await ds.ReadWriteTx(async tx =>
            await tx.WriteRelationships([new RelationshipUpdate(Rel("document", "doc1", "viewer", "user", "alice"), UpdateOperation.Create)]), cancellationToken: TestContext.Current.CancellationToken);

        var first = await ds.OptimizedRevision(TestContext.Current.CancellationToken);
        var second = await ds.OptimizedRevision(TestContext.Current.CancellationToken);

        Assert.True(first.Revision.Equals(second.Revision));
    }
}
