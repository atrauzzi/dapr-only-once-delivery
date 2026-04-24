
using System.Reflection;
using CommunityToolkit.Aspire.Hosting.Dapr;

var executingPath = Path.GetDirectoryName(Assembly.GetExecutingAssembly().Location) ?? throw new("Where am I?");

var daprSidecarOptions = new DaprSidecarOptions
{
    LogLevel = "debug",
    ResourcesPaths =
    [
        Path.Join(executingPath, "Resources/dapr"),
    ],
};

var builder = DistributedApplication.CreateBuilder(args);

var username = builder.AddParameter("username", "local");
var password = builder.AddParameter("password", "zxczxc123");

// var valkey = builder.AddValkey("valkey", port: 63790, password: password);
var kafka = builder.AddKafka("kafka", port: 9092);
var postgres = builder.AddPostgres("postgres", username, password, port: 5432);
postgres.AddDatabase("dapr-state", "dapr_state");

builder
    .AddProject<Projects.Heartbeat>("heartbeat")
    .WaitFor(postgres)
    .WaitFor(kafka)
    // .WaitFor(valkey)
    .WithDaprSidecar(daprSidecarOptions);

builder
    .AddProject<Projects.Processor>("processor")
    .WaitFor(postgres)
    .WaitFor(kafka)
    // .WaitFor(valkey)
    .WithDaprSidecar(daprSidecarOptions);

builder
    .AddProject<Projects.Consumer>("consumer")
    .WaitFor(postgres)
    .WaitFor(kafka)
    // .WaitFor(valkey)
    .WithDaprSidecar(daprSidecarOptions);

builder.Build().Run();
