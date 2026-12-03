using Microsoft.Extensions.Configuration;

var builder = DistributedApplication.CreateBuilder(args);
var dashboardEnabled = builder.ExecutionContext.IsRunMode &&
    builder.Configuration.GetValue("Orleans:Dashboard:Enabled", true);

// Select the major version before choosing the volume mount layout.
var postgres = builder.AddPostgres("postgres")
    .WithImageTag("17-alpine")
    .WithDataVolume();
var database = postgres.AddDatabase("OrleansStorage", "spiceport");

var initializer = builder.AddDotnetProject("storage-init", "../Spiceport.StorageInitializer/Spiceport.StorageInitializer.csproj")
    .WithReference(database)
    .WaitFor(database);

var api = builder.AddDotnetProject("api", "../../src/Spiceport.Api/Spiceport.Api.csproj", options => options.ExcludeLaunchProfile = true)
    .WithHttpEndpoint(name: "http")
    .WithHttpsEndpoint(name: "https")
    // The HTTPS proxy must negotiate HTTP/2 for authzed gRPC clients such as zed.
    .WithEndpoint("https", endpoint => endpoint.Transport = "http2")
    .WithEnvironment("Orleans__Dashboard__Enabled", dashboardEnabled ? "true" : "false")
    .WithReference(database)
    .WaitForCompletion(initializer)
    .WithHttpHealthCheck("/health", endpointName: "http");

if (builder.ExecutionContext.IsRunMode)
    api.WithEnvironment("ASPNETCORE_ENVIRONMENT", "Development");
if (dashboardEnabled)
    api.WithUrl("/orleans/", "Orleans Dashboard");

builder.Build().Run();
