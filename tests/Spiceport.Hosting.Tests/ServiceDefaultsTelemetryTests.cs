using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Exporter;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Spiceport.ServiceDefaults;

namespace Spiceport.Hosting.Tests;

public sealed class ServiceDefaultsTelemetryTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("http/protobuf")]
    [InlineData("grpc")]
    public async Task Telemetry_initializes_and_exports_all_signals_only_when_configured(string? protocol)
    {
        var ct = TestContext.Current.CancellationToken;
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["OTEL_EXPORTER_OTLP_ENDPOINT"] = protocol is null ? null : "http://collector.test:4318",
            ["OTEL_EXPORTER_OTLP_PROTOCOL"] = protocol,
            ["OTEL_EXPORTER_OTLP_HEADERS"] = "x-spiceport-test=compatibility",
        });
        builder.AddServiceDefaults();

        // Intercept the real exporters' serialized requests: no collector or listening socket is started.
        using var transport = new CapturingTransport();
        builder.Services.ConfigureAll<OtlpExporterOptions>(options =>
            options.HttpClientFactory = () => new HttpClient(transport, disposeHandler: false));
        using var host = builder.Build();

        // Initialize only telemetry services, without starting a web host or listening socket.
        foreach (var service in host.Services.GetServices<IHostedService>())
        {
            if (service is IHostedLifecycleService lifecycle)
                await lifecycle.StartingAsync(ct);
            await service.StartAsync(ct);
        }

        var traces = host.Services.GetRequiredService<TracerProvider>();
        var metrics = host.Services.GetRequiredService<MeterProvider>();
        var logs = host.Services.GetRequiredService<LoggerProvider>();
        using var source = new ActivitySource("Microsoft.Orleans.Application");
        using (var activity = source.StartActivity("telemetry-upgrade-probe"))
            Assert.NotNull(activity);
        using var meter = new Meter("Npgsql");
        meter.CreateCounter<long>("spiceport.telemetry.probe").Add(1);
        host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Spiceport.TelemetryProbe")
            .LogInformation("OpenTelemetry upgrade probe");

        Assert.True(traces.ForceFlush(5_000));
        Assert.True(metrics.ForceFlush(5_000));
        Assert.True(logs.ForceFlush(5_000));

        var requests = transport.Requests.ToArray();
        if (protocol is null)
        {
            Assert.Empty(requests);
            return;
        }

        var expected = protocol == "grpc"
            ? new[]
            {
                ("/opentelemetry.proto.collector.trace.v1.TraceService/Export", "telemetry-upgrade-probe"),
                ("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export", "spiceport.telemetry.probe"),
                ("/opentelemetry.proto.collector.logs.v1.LogsService/Export", "OpenTelemetry upgrade probe"),
            }
            : new[]
            {
                ("/v1/traces", "telemetry-upgrade-probe"),
                ("/v1/metrics", "spiceport.telemetry.probe"),
                ("/v1/logs", "OpenTelemetry upgrade probe"),
            };
        foreach (var (path, payload) in expected)
            Assert.Contains(requests, request => request.Path == path &&
                Encoding.UTF8.GetString(request.Body).Contains(payload, StringComparison.Ordinal));
        Assert.All(requests, request =>
        {
            Assert.Equal("collector.test", request.Host);
            Assert.Equal("compatibility", request.Header);
            Assert.Equal(protocol == "grpc" ? "application/grpc" : "application/x-protobuf", request.ContentType);
            Assert.NotEmpty(request.Body);
        });
    }

    private sealed record ExportRequest(string Host, string Path, string? Header, string? ContentType, byte[] Body);

    private sealed class CapturingTransport : HttpMessageHandler
    {
        public ConcurrentQueue<ExportRequest> Requests { get; } = new();

        // HTTP/protobuf uses synchronous sends; gRPC uses the asynchronous handler below.
        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken) =>
            SendAsync(request, cancellationToken).GetAwaiter().GetResult();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = request.RequestUri ?? throw new InvalidOperationException("Exporter request has no URI.");
            var content = request.Content ?? throw new InvalidOperationException("Exporter request has no body.");
            Requests.Enqueue(new ExportRequest(uri.Host, uri.AbsolutePath,
                request.Headers.TryGetValues("x-spiceport-test", out var values) ? string.Join(",", values) : null,
                content.Headers.ContentType?.MediaType, await content.ReadAsByteArrayAsync(cancellationToken)));

            var grpc = content.Headers.ContentType?.MediaType == "application/grpc";
            var response = new HttpResponseMessage(HttpStatusCode.OK)
            {
                Version = grpc ? HttpVersion.Version20 : HttpVersion.Version11,
                Content = new ByteArrayContent(grpc ? new byte[5] : []),
            };
            response.Content.Headers.ContentType = new MediaTypeHeaderValue(grpc ? "application/grpc" : "application/x-protobuf");
            if (grpc)
                response.TrailingHeaders.Add("grpc-status", "0");
            return response;
        }
    }
}
