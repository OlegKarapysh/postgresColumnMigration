using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Engines;
using BenchmarkDotNet.Jobs;

namespace PostgresColumnMigrationTest.Benchmarks;

public static class BenchmarkConfig
{
    /// <summary>
    /// A single backfill takes seconds and moves ~500 MB through Postgres, so the default
    /// throughput strategy — which calibrates by invoking the method many times — is unusable
    /// here. RunStrategy.Monitoring with one invocation per iteration is the right shape for
    /// long, side-effecting, I/O-bound work: it measures whole invocations and leaves room for
    /// [IterationSetup] to reset the database in between.
    /// </summary>
    public static IConfig Create() =>
        DefaultConfig.Instance.AddJob(Job.Default
            .WithStrategy(RunStrategy.Monitoring)
            .WithLaunchCount(1)
            .WithWarmupCount(1)
            .WithIterationCount(5)
            .WithInvocationCount(1)
            .WithUnrollFactor(1));
}
