#pragma warning disable CA1724 // Nested test type names are fine
#pragma warning disable CA1849, VSTHRD103 // Workflows cancel synchronously

namespace Temporalio.Tests.Worker;

using System.Collections.Concurrent;
using System.Text;
using Temporalio.Activities;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Worker;
using Temporalio.Workflows;
using Xunit;
using Xunit.Abstractions;

/// <summary>
/// End-to-end tests for speculative blocks. Apart from
/// <see cref="SpeculativeAsync_NoCapability_RunsNormally" />, these need a server with the
/// optimistic start namespace capability.
/// </summary>
public class WorkflowSpeculativeTests : WorkflowEnvironmentTestBase
{
    private static readonly TimeSpan ActTimeout = TimeSpan.FromSeconds(30);

    // Lets workflows, activities and test code coordinate on one run. Keyed by workflow ID.
    private static readonly ConcurrentDictionary<string, TaskCompletionSource> Gates = new();

    public WorkflowSpeculativeTests(ITestOutputHelper output, WorkflowEnvironment env)
        : base(output, env)
    {
    }

    public class Activities
    {
        public ConcurrentQueue<(int Attempt, bool Optimistic)> Attempts { get; } = new();

        public bool SawCancel { get; private set; }

        public ConcurrentDictionary<string, ActivityTimeouts> Timeouts { get; } = new();

        [Activity]
        public string Echo(string value) => value;

        [Activity]
        public async Task<string> WaitForGateAsync(string value, string gate)
        {
            var workflowId = ActivityExecutionContext.Current.Info.WorkflowId!;
            Gate(workflowId, $"{value}-started").TrySetResult();
            await Gate(workflowId, gate).Task.WaitAsync(
                ActivityExecutionContext.Current.CancellationToken);
            return value;
        }

        [Activity]
        public void RecordTimeouts(string label)
        {
            var info = ActivityExecutionContext.Current.Info;
            Timeouts[label] = new(
                IsOptimistic(info.TaskToken),
                info.ScheduleToCloseTimeout,
                info.StartToCloseTimeout,
                info.HeartbeatTimeout);
        }

        [Activity]
        public string FailFirstAttempt()
        {
            var info = ActivityExecutionContext.Current.Info;
            Attempts.Enqueue((info.Attempt, IsOptimistic(info.TaskToken)));
            if (info.Attempt == 1)
            {
                throw new ApplicationFailureException("first attempt fails");
            }
            return "done";
        }

        [Activity]
        public async Task WaitForCancelAsync()
        {
            try
            {
                await Task.Delay(Timeout.Infinite, ActivityExecutionContext.Current.CancellationToken);
            }
            catch (OperationCanceledException)
            {
                SawCancel = true;
                throw;
            }
        }
    }

    [Workflow]
    public class ExampleWorkflow
    {
        [WorkflowRun]
        public async Task<string[]> RunAsync()
        {
            var order = new List<string>();
            await Workflow.SpeculativeAsync(async () =>
            {
                var act1 = Workflow.ExecuteActivityAsync(
                    (Activities a) => a.WaitForGateAsync("act1", "act2-observed"), Options("act1"));
                var act2 = Workflow.ExecuteActivityAsync(
                    (Activities a) => a.Echo("act2"), Options("act2"));
                var first = await Workflow.WhenAnyAsync(act1, act2);
                order.Add(await first);
                // Only now let act1 finish, so it resolves after act2
                Gate(Workflow.Info.WorkflowId, "act2-observed").TrySetResult();
                order.Add(await (first == act1 ? act2 : act1));
                await Workflow.DelayAsync(TimeSpan.FromMilliseconds(100));
                // Released by the test once the activity is handed off at the 80% deadline
                order.Add(await Workflow.ExecuteActivityAsync(
                    (Activities a) => a.WaitForGateAsync("act3", "act3-release"), Options("act3")));
            });
            return order.ToArray();
        }
    }

    [Workflow]
    public class TimeWorkflow
    {
        [WorkflowRun]
        public Task<double> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            var before = Workflow.UtcNow;
            await Workflow.DelayAsync(TimeSpan.FromMilliseconds(300));
            return (Workflow.UtcNow - before).TotalMilliseconds;
        });
    }

    [Workflow]
    public class ActivityAndTimerWorkflow
    {
        [WorkflowRun]
        public Task<string> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            var first = await Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("first"), Options("first"));
            await Workflow.DelayAsync(TimeSpan.FromMilliseconds(100));
            var second = await Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("second"), Options("second"));
            return $"{first} {second}";
        });
    }

    [Workflow]
    public class RetryWorkflow
    {
        [WorkflowRun]
        public Task<string> RunAsync() => Workflow.SpeculativeAsync(() =>
            Workflow.ExecuteActivityAsync(
                (Activities a) => a.FailFirstAttempt(),
                new()
                {
                    StartToCloseTimeout = ActTimeout,
                    RetryPolicy = new()
                    {
                        InitialInterval = TimeSpan.FromMilliseconds(100),
                        BackoffCoefficient = 1,
                        MaximumAttempts = 2,
                    },
                }));
    }

    [Workflow]
    public class SignalWorkflow
    {
        private bool signaled;

        [WorkflowRun]
        public async Task<bool> RunAsync()
        {
            var signaledBeforeResult = await Workflow.SpeculativeAsync(async () =>
            {
                await Workflow.ExecuteActivityAsync(
                    (Activities a) => a.WaitForGateAsync("act", "act-release"), Options("act"));
                return signaled;
            });
            await Workflow.WaitConditionAsync(() => signaled);
            return signaledBeforeResult;
        }

        [WorkflowSignal]
        public Task SignalAsync()
        {
            signaled = true;
            return Task.CompletedTask;
        }
    }

    [Workflow]
    public class LocalActivityWorkflow
    {
        [WorkflowRun]
        public async Task RunAsync()
        {
            try
            {
                await Workflow.SpeculativeAsync(() => Workflow.ExecuteLocalActivityAsync(
                    (Activities a) => a.Echo("local"),
                    new() { StartToCloseTimeout = ActTimeout }));
            }
            catch (InvalidOperationException)
            {
                // Swallowing the error must not let the workflow task succeed
            }
        }
    }

    [Workflow]
    public class CancelWorkflow
    {
        [WorkflowRun]
        public Task<string> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            using var cancelSource = CancellationTokenSource.CreateLinkedTokenSource(
                Workflow.CancellationToken);
            var act = Workflow.ExecuteActivityAsync(
                (Activities a) => a.WaitForCancelAsync(),
                new()
                {
                    ActivityId = "act",
                    StartToCloseTimeout = ActTimeout,
                    CancellationToken = cancelSource.Token,
                    CancellationType = ActivityCancellationType.WaitCancellationCompleted,
                });
            await Workflow.DelayAsync(TimeSpan.FromMilliseconds(500));
            cancelSource.Cancel();
            try
            {
                await act;
                return "completed";
            }
            catch (ActivityFailureException e) when (e.InnerException is CanceledFailureException)
            {
                return "cancelled";
            }
        });
    }

    [Workflow]
    public class OutlivingTaskWorkflow
    {
        [WorkflowRun]
        public async Task RunAsync()
        {
            var blockExited = false;
            Task? outliving = null;
            await Workflow.SpeculativeAsync(async () =>
            {
                outliving = Workflow.RunTaskAsync(async () =>
                {
                    await Workflow.WaitConditionAsync(() => blockExited);
                    await Workflow.DelayAsync(TimeSpan.FromMilliseconds(10));
                });
                await Workflow.DelayAsync(TimeSpan.FromMilliseconds(10));
            });
            blockExited = true;
            await outliving!;
        }
    }

    [Workflow]
    public class TimeoutsWorkflow
    {
        [WorkflowRun]
        public async Task RunAsync()
        {
            static ActivityOptions StartToCloseOnly() =>
                new() { StartToCloseTimeout = TimeSpan.FromSeconds(30) };
            static ActivityOptions LongHeartbeat() => new()
            {
                StartToCloseTimeout = TimeSpan.FromSeconds(30),
                HeartbeatTimeout = TimeSpan.FromSeconds(45),
            };
            await Workflow.ExecuteActivityAsync(
                (Activities a) => a.RecordTimeouts("normal"), StartToCloseOnly());
            await Workflow.ExecuteActivityAsync(
                (Activities a) => a.RecordTimeouts("normal-heartbeat"), LongHeartbeat());
            await Workflow.SpeculativeAsync(async () =>
            {
                await Workflow.ExecuteActivityAsync(
                    (Activities a) => a.RecordTimeouts("optimistic"), StartToCloseOnly());
                await Workflow.ExecuteActivityAsync(
                    (Activities a) => a.RecordTimeouts("optimistic-heartbeat"), LongHeartbeat());
            });
        }
    }

    [Workflow]
    public class SequentialBlocksWorkflow
    {
        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            var results = new List<string>();
            foreach (var id in new[] { "a", "b", "c" })
            {
                results.Add(await Workflow.SpeculativeAsync(() =>
                    Workflow.ExecuteActivityAsync((Activities a) => a.Echo(id), Options(id))));
            }
            return string.Join(" ", results);
        }
    }

    [Workflow]
    public class ExitWithRunningActivityWorkflow
    {
        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            Task<string>? act = null;
            await Workflow.SpeculativeAsync(() =>
            {
                act = Workflow.ExecuteActivityAsync(
                    (Activities a) => a.WaitForGateAsync("act", "act-release"), Options("act"));
                return Task.CompletedTask;
            });
            return await act!;
        }
    }

    [Fact]
    public async Task SpeculativeAsync_DesignExample_KeepsObservedOrderAndHandsOffLongActivity()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ExampleWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ExampleWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!)
                {
                    // The window is checkpointed at 80% of this
                    TaskTimeout = TimeSpan.FromSeconds(2),
                });

            // act3 is still running when the window ends, and must reach the server as pending
            await Gate(handle.Id, "act3-started").Task.WaitAsync(TimeSpan.FromSeconds(10));
            await AssertMore.EventuallyAsync(async () =>
            {
                var desc = await handle.DescribeAsync();
                var pending = Assert.Single(desc.RawDescription.PendingActivities);
                Assert.Equal("act3", pending.ActivityId);
            });
            Gate(handle.Id, "act3-release").SetResult();
            Assert.Equal(new[] { "act2", "act1", "act3" }, await handle.GetResultAsync());

            var events = await FetchEventsAsync(handle);
            var described = events.Select(Describe).ToList();
            Assert.Equal(
                new[]
                {
                    "WorkflowTaskCompleted",
                    "ActivityTaskScheduled act1 optimistic",
                    "ActivityTaskScheduled act2 optimistic",
                    "ActivityTaskStarted 6 optimistic",
                    "ActivityTaskCompleted 6 optimistic",
                    "ActivityTaskStarted 5 optimistic",
                    "ActivityTaskCompleted 5 optimistic",
                    "TimerStarted 1 optimistic",
                    "TimerFired 1 optimistic",
                    "ActivityTaskScheduled act3 optimistic",
                },
                described.Skip(3).Take(10));
            Assert.Contains("ActivityTaskStarted 13", described);
            Assert.Contains("ActivityTaskCompleted 13", described);
            Assert.DoesNotContain("WorkflowTaskTimedOut", described);
            await AssertReplaySucceedsAsync<ExampleWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_Delay_AdvancesWorkflowTime()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<TimeWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (TimeWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            var elapsedMs = await handle.GetResultAsync();
            Assert.True(elapsedMs >= 300, $"Workflow time only moved {elapsedMs}ms");

            var events = await FetchEventsAsync(handle);
            Assert.Equal(
                new[]
                {
                    "WorkflowTaskCompleted",
                    "TimerStarted 1 optimistic",
                    "TimerFired 1 optimistic",
                    "WorkflowExecutionCompleted",
                },
                events.Skip(3).Select(Describe));
            // Workflow time after the delay is what the server recorded, so replay matches it
            var taskStarted = events.Single(e => e.EventType == EventType.WorkflowTaskStarted);
            var fired = events.Single(e => e.EventType == EventType.TimerFired);
            var recordedMs = (fired.TimerFiredEventAttributes.OptimisticResolution.WorkflowTime.ToDateTime() -
                taskStarted.EventTime.ToDateTime()).TotalMilliseconds;
            Assert.Equal(recordedMs, elapsedMs, 3);
            await AssertReplaySucceedsAsync<TimeWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_ActivityAndTimer_RunInOneWorkflowTask()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ActivityAndTimerWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ActivityAndTimerWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            Assert.Equal("first second", await handle.GetResultAsync());
            var events = await FetchEventsAsync(handle);
            Assert.Equal(
                new[]
                {
                    "WorkflowTaskCompleted",
                    "ActivityTaskScheduled first optimistic",
                    "ActivityTaskStarted 5 optimistic",
                    "ActivityTaskCompleted 5 optimistic",
                    "TimerStarted 1 optimistic",
                    "TimerFired 1 optimistic",
                    "ActivityTaskScheduled second optimistic",
                    "ActivityTaskStarted 10 optimistic",
                    "ActivityTaskCompleted 10 optimistic",
                    "WorkflowExecutionCompleted",
                },
                events.Skip(3).Select(Describe));
            await AssertReplaySucceedsAsync<ActivityAndTimerWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_SequentialBlocks_ShareOneWindow()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<SequentialBlocksWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (SequentialBlocksWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            Assert.Equal("a b c", await handle.GetResultAsync());
            // Each block exits in the activation that enters the next one, so the window goes on
            Assert.Equal(
                new[]
                {
                    "WorkflowTaskCompleted",
                    "ActivityTaskScheduled a optimistic",
                    "ActivityTaskStarted 5 optimistic",
                    "ActivityTaskCompleted 5 optimistic",
                    "ActivityTaskScheduled b optimistic",
                    "ActivityTaskStarted 8 optimistic",
                    "ActivityTaskCompleted 8 optimistic",
                    "ActivityTaskScheduled c optimistic",
                    "ActivityTaskStarted 11 optimistic",
                    "ActivityTaskCompleted 11 optimistic",
                    "WorkflowExecutionCompleted",
                },
                (await FetchEventsAsync(handle)).Skip(3).Select(Describe));
            await AssertReplaySucceedsAsync<SequentialBlocksWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_BlockExit_HandsOffRunningActivity()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ExitWithRunningActivityWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ExitWithRunningActivityWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!)
                {
                    // Long enough that only the block exit can end the window during the test
                    TaskTimeout = TimeSpan.FromMinutes(1),
                });
            await Gate(handle.Id, "act-started").Task.WaitAsync(TimeSpan.FromSeconds(10));
            await AssertMore.EventuallyAsync(async () =>
            {
                var desc = await handle.DescribeAsync();
                Assert.Equal("act", Assert.Single(desc.RawDescription.PendingActivities).ActivityId);
            });
            Gate(handle.Id, "act-release").SetResult();
            Assert.Equal("act", await handle.GetResultAsync());
            var described = (await FetchEventsAsync(handle)).Select(Describe).ToList();
            Assert.Equal("ActivityTaskScheduled act optimistic", described[4]);
            Assert.Contains("ActivityTaskCompleted 5", described);
            await AssertReplaySucceedsAsync<ExitWithRunningActivityWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_OptimisticActivityTimeouts_FilledInLikeServer()
    {
        await AssertOptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<TimeoutsWorkflow>(
            async worker =>
            {
                var runTimeout = TimeSpan.FromMinutes(2);
                var handle = await Client.StartWorkflowAsync(
                    (TimeoutsWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!)
                    {
                        RunTimeout = runTimeout,
                    });
                await handle.GetResultAsync();

                // Schedule-to-close defaults to the run timeout, and heartbeat is capped at
                // start-to-close. A zero heartbeat timeout surfaces as null.
                var startToClose = TimeSpan.FromSeconds(30);
                Assert.Equal(
                    new ActivityTimeouts(true, runTimeout, startToClose, null),
                    activities.Timeouts["optimistic"]);
                Assert.Equal(
                    new ActivityTimeouts(true, runTimeout, startToClose, startToClose),
                    activities.Timeouts["optimistic-heartbeat"]);
                // Server-dispatched tasks for the same options carry the same timeouts
                Assert.Equal(
                    activities.Timeouts["optimistic"] with { Optimistic = false },
                    activities.Timeouts["normal"]);
                Assert.Equal(
                    activities.Timeouts["optimistic-heartbeat"] with { Optimistic = false },
                    activities.Timeouts["normal-heartbeat"]);
            },
            activities);
    }

    [Fact]
    public async Task SpeculativeAsync_ActivityFailure_IsRetriedByServer()
    {
        await AssertOptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<RetryWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (RetryWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("done", await handle.GetResultAsync());
                // The retry is dispatched by the server, so it is not optimistic
                Assert.Equal(new[] { (1, true), (2, false) }, activities.Attempts);

                var events = await FetchEventsAsync(handle);
                var scheduled = Assert.Single(
                    events, e => e.EventType == EventType.ActivityTaskScheduled);
                Assert.NotNull(scheduled.ActivityTaskScheduledEventAttributes.OptimisticStart);
                var started = Assert.Single(
                    events, e => e.EventType == EventType.ActivityTaskStarted)
                    .ActivityTaskStartedEventAttributes;
                Assert.Equal(2, started.Attempt);
                Assert.False(started.OptimisticResolution);
                Assert.Equal("first attempt fails", started.LastFailure.Message);
                await AssertReplaySucceedsAsync<RetryWorkflow>(handle);
            },
            activities);
    }

    [Fact]
    public async Task SpeculativeAsync_SignalDuringWindow_DeliveredAfterCheckpoint()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<SignalWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (SignalWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            // The optimistic activity keeps the window open while the signal arrives
            await Gate(handle.Id, "act-started").Task.WaitAsync(TimeSpan.FromSeconds(10));
            await handle.SignalAsync(wf => wf.SignalAsync());
            Gate(handle.Id, "act-release").SetResult();
            Assert.False(await handle.GetResultAsync());

            var described = (await FetchEventsAsync(handle)).Select(Describe).ToList();
            var completed = described.IndexOf("ActivityTaskCompleted 5 optimistic");
            var signaled = described.IndexOf("WorkflowExecutionSignaled");
            Assert.True(completed >= 0, string.Join("\n", described));
            Assert.True(signaled > completed, string.Join("\n", described));
            await AssertReplaySucceedsAsync<SignalWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_LocalActivity_FailsWorkflowTask()
    {
        await ExecuteWorkerAsync<LocalActivityWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (LocalActivityWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            await WorkflowWorkerTests.AssertTaskFailureContainsEventuallyAsync(
                handle, "Cannot schedule local activity Echo inside a speculative block");
            await handle.TerminateAsync();
        });
    }

    [Fact]
    public async Task SpeculativeAsync_CancelOptimisticActivity_ResolvesCanceled()
    {
        await AssertOptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<CancelWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (CancelWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("cancelled", await handle.GetResultAsync());
                Assert.True(activities.SawCancel);

                Assert.Equal(
                    new[]
                    {
                        "WorkflowTaskCompleted",
                        "ActivityTaskScheduled act optimistic",
                        "TimerStarted 1 optimistic",
                        "TimerFired 1 optimistic",
                        "ActivityTaskCancelRequested",
                        "ActivityTaskStarted 5 optimistic",
                        "ActivityTaskCanceled 5 optimistic",
                        "WorkflowExecutionCompleted",
                    },
                    (await FetchEventsAsync(handle)).Skip(3).Select(Describe));
                await AssertReplaySucceedsAsync<CancelWorkflow>(handle);
            },
            activities);
    }

    [Fact]
    public async Task SpeculativeAsync_TaskOutlivingBlock_IssuesNormalCommands()
    {
        await AssertOptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<OutlivingTaskWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (OutlivingTaskWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            await handle.GetResultAsync();
            var described = (await FetchEventsAsync(handle)).Select(Describe).ToList();
            Assert.Contains("TimerStarted 1 optimistic", described);
            Assert.Contains("TimerStarted 2", described);
            Assert.Contains("TimerFired 2", described);
            await AssertReplaySucceedsAsync<OutlivingTaskWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_NoCapability_RunsNormally()
    {
        // The stock dev server does not have the optimistic start capability
        await using var env = await Temporalio.Testing.WorkflowEnvironment.StartLocalAsync();
        var capabilities = (await env.Client.WorkflowService.DescribeNamespaceAsync(
            new() { Namespace = env.Client.Options.Namespace })).NamespaceInfo.Capabilities;
        Assert.False(capabilities?.OptimisticStart ?? false);

        await ExecuteWorkerAsync<ActivityAndTimerWorkflow>(
            async worker =>
            {
                var handle = await env.Client.StartWorkflowAsync(
                    (ActivityAndTimerWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("first second", await handle.GetResultAsync());
                var events = await FetchEventsAsync(handle);
                Assert.DoesNotContain(events, e => Describe(e).EndsWith(" optimistic"));
                Assert.Equal(
                    new[]
                    {
                        EventType.ActivityTaskScheduled,
                        EventType.TimerStarted,
                        EventType.ActivityTaskScheduled,
                    },
                    events.Select(e => e.EventType).Where(t =>
                        t is EventType.ActivityTaskScheduled or EventType.TimerStarted));
                // Each command is a round trip to the server
                Assert.Equal(
                    4, events.Count(e => e.EventType == EventType.WorkflowTaskCompleted));
                await AssertReplaySucceedsAsync<ActivityAndTimerWorkflow>(handle);
            },
            client: env.Client);
    }

    public record ActivityTimeouts(
        bool Optimistic,
        TimeSpan? ScheduleToClose,
        TimeSpan? StartToClose,
        TimeSpan? Heartbeat);

    private static ActivityOptions Options(string activityId) =>
        new() { ActivityId = activityId, StartToCloseTimeout = ActTimeout };

    private static TaskCompletionSource Gate(string workflowId, string name) =>
        Gates.GetOrAdd(
            $"{workflowId}/{name}",
            _ => new(TaskCreationOptions.RunContinuationsAsynchronously));

    private static bool IsOptimistic(byte[] taskToken) =>
        Encoding.ASCII.GetString(taskToken).StartsWith("optimistic_act_", StringComparison.Ordinal);

    private static string Describe(HistoryEvent e)
    {
        static string Flag(bool set) => set ? " optimistic" : string.Empty;
        return e.AttributesCase switch
        {
            HistoryEvent.AttributesOneofCase.ActivityTaskScheduledEventAttributes =>
                $"{e.EventType} {e.ActivityTaskScheduledEventAttributes.ActivityId}" +
                Flag(e.ActivityTaskScheduledEventAttributes.OptimisticStart != null),
            HistoryEvent.AttributesOneofCase.ActivityTaskStartedEventAttributes =>
                $"{e.EventType} {e.ActivityTaskStartedEventAttributes.ScheduledEventId}" +
                Flag(e.ActivityTaskStartedEventAttributes.OptimisticResolution),
            HistoryEvent.AttributesOneofCase.ActivityTaskCompletedEventAttributes =>
                $"{e.EventType} {e.ActivityTaskCompletedEventAttributes.ScheduledEventId}" +
                Flag(e.ActivityTaskCompletedEventAttributes.OptimisticResolution != null),
            HistoryEvent.AttributesOneofCase.ActivityTaskCanceledEventAttributes =>
                $"{e.EventType} {e.ActivityTaskCanceledEventAttributes.ScheduledEventId}" +
                Flag(e.ActivityTaskCanceledEventAttributes.OptimisticResolution != null),
            HistoryEvent.AttributesOneofCase.TimerStartedEventAttributes =>
                $"{e.EventType} {e.TimerStartedEventAttributes.TimerId}" +
                Flag(e.TimerStartedEventAttributes.OptimisticStart != null),
            HistoryEvent.AttributesOneofCase.TimerFiredEventAttributes =>
                $"{e.EventType} {e.TimerFiredEventAttributes.TimerId}" +
                Flag(e.TimerFiredEventAttributes.OptimisticResolution != null),
            _ => e.EventType.ToString(),
        };
    }

    private static async Task<IReadOnlyList<HistoryEvent>> FetchEventsAsync(WorkflowHandle handle) =>
        (await handle.FetchHistoryAsync()).Events.ToList();

    private static async Task AssertReplaySucceedsAsync<TWorkflow>(WorkflowHandle handle)
    {
        var replayer = new WorkflowReplayer(
            new WorkflowReplayerOptions().AddWorkflow<TWorkflow>());
        await replayer.ReplayWorkflowAsync(await handle.FetchHistoryAsync());
    }

    private async Task AssertOptimisticStartSupportedAsync()
    {
        var resp = await Client.WorkflowService.DescribeNamespaceAsync(
            new() { Namespace = Client.Options.Namespace });
        Assert.True(
            resp.NamespaceInfo.Capabilities?.OptimisticStart ?? false,
            "Speculative block tests need a server with the optimistic start capability. " +
            "Point TEMPORAL_TEST_CLIENT_TARGET_HOST at one.");
    }

    private async Task ExecuteWorkerAsync<TWorkflow>(
        Func<TemporalWorker, Task> action,
        Activities? activities = null,
        ITemporalClient? client = null)
    {
        var options = new TemporalWorkerOptions($"tq-{Guid.NewGuid()}").
            AddWorkflow<TWorkflow>().
            AddAllActivities(activities ?? new Activities());
        options.Interceptors = new[] { new XunitExceptionInterceptor() };
        using var worker = new TemporalWorker(client ?? Client, options);
        await worker.ExecuteAsync(() => action(worker));
    }
}
