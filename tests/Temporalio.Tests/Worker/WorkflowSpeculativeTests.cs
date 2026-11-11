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
/// End-to-end tests for speculative blocks. Every test runs against servers with and without the
/// optimistic start namespace capability. Without it nothing starts optimistically, so workflows
/// must behave the same while history stays free of optimistic flags.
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

        public ConcurrentQueue<(string ActivityId, ActivityCancelReason Reason)> Cancels { get; } = new();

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
            // Activities the server dispatched only learn about cancellation through heartbeats
            try
            {
                while (true)
                {
                    ActivityExecutionContext.Current.Heartbeat();
                    await Task.Delay(
                        TimeSpan.FromMilliseconds(50),
                        ActivityExecutionContext.Current.CancellationToken);
                }
            }
            catch (OperationCanceledException)
            {
                RecordCancel();
                throw;
            }
        }

        [Activity]
        public async Task<string> HangOnFirstAttemptAsync()
        {
            var info = ActivityExecutionContext.Current.Info;
            if (info.Attempt > 1)
            {
                return $"attempt {info.Attempt}";
            }
            try
            {
                await Task.Delay(Timeout.Infinite, ActivityExecutionContext.Current.CancellationToken);
                return "unreachable";
            }
            catch (OperationCanceledException)
            {
                RecordCancel();
                throw;
            }
        }

        private void RecordCancel()
        {
            var context = ActivityExecutionContext.Current;
            Cancels.Enqueue((context.Info.ActivityId, context.CancelReason));
            Gate(context.Info.WorkflowId!, $"{context.Info.ActivityId}-cancelled").TrySetResult();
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
                    HeartbeatTimeout = TimeSpan.FromSeconds(5),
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
    public class CancelActivityAndTimerWorkflow
    {
        [WorkflowRun]
        public Task<string[]> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            using var cancelSource = CancellationTokenSource.CreateLinkedTokenSource(
                Workflow.CancellationToken);
            var act = Workflow.ExecuteActivityAsync(
                (Activities a) => a.WaitForCancelAsync(),
                new()
                {
                    ActivityId = "act",
                    StartToCloseTimeout = ActTimeout,
                    HeartbeatTimeout = TimeSpan.FromSeconds(5),
                    CancellationToken = cancelSource.Token,
                    CancellationType = ActivityCancellationType.WaitCancellationCompleted,
                });
            var timer = Workflow.DelayAsync(TimeSpan.FromHours(1), cancelSource.Token);
            await Workflow.DelayAsync(TimeSpan.FromMilliseconds(300));
            cancelSource.Cancel();
            return new[] { await OutcomeAsync(act), await OutcomeAsync(timer) };
        });
    }

    [Workflow]
    public class ScheduleAndCancelWorkflow
    {
        [WorkflowRun]
        public Task<string[]> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            var before = Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("before"), Options("before"));
            var timerBefore = Workflow.DelayAsync(TimeSpan.FromMilliseconds(50));
            using var cancelSource = new CancellationTokenSource();
            var options = Options("cancelled");
            options.CancellationToken = cancelSource.Token;
            var cancelled = Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("cancelled"), options);
            // The command and its cancel go out in the same activation
            cancelSource.Cancel();
            // Never even scheduled
            var alreadyCancelled = Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("already-cancelled"), options);
            var after = Workflow.ExecuteActivityAsync(
                (Activities a) => a.Echo("after"), Options("after"));
            var timerAfter = Workflow.DelayAsync(TimeSpan.FromMilliseconds(100));
            var results = new[]
            {
                await OutcomeAsync(cancelled),
                await OutcomeAsync(alreadyCancelled),
                await before,
                await after,
            };
            await Workflow.WhenAllAsync(timerBefore, timerAfter);
            return results;
        });
    }

    [Workflow]
    public class TimerCancelRaceWorkflow
    {
        [WorkflowRun]
        public Task<string> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            using var cancel1 = new CancellationTokenSource();
            using var cancel2 = new CancellationTokenSource();
            var timer1 = Workflow.DelayAsync(TimeSpan.FromMilliseconds(300), cancel1.Token);
            var timer2 = Workflow.DelayAsync(TimeSpan.FromMilliseconds(300), cancel2.Token);
            // Both fire together, so the other one's firing may already be known to Core
            var first = await Workflow.WhenAnyAsync(timer1, timer2);
            (first == timer1 ? cancel2 : cancel1).Cancel();
            return first == timer1 ? "1" : "2";
        });
    }

    [Workflow]
    public class CloseWithRunningActivityWorkflow
    {
        [WorkflowRun]
        public Task<string> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            _ = Workflow.ExecuteActivityAsync(
                (Activities a) => a.WaitForCancelAsync(),
                new()
                {
                    ActivityId = "act",
                    StartToCloseTimeout = ActTimeout,
                    HeartbeatTimeout = TimeSpan.FromSeconds(5),
                });
            await Workflow.DelayAsync(TimeSpan.FromMilliseconds(200));
            return "done";
        });
    }

    [Workflow]
    public class ServerTimeoutWorkflow
    {
        [WorkflowRun]
        public Task<string[]> RunAsync() => Workflow.SpeculativeAsync(async () =>
        {
            static ActivityOptions TimeoutOptions(string activityId, int maximumAttempts) => new()
            {
                ActivityId = activityId,
                // The window ends at this deadline, so the activity is handed off as it times out
                StartToCloseTimeout = TimeSpan.FromSeconds(2),
                RetryPolicy = new()
                {
                    InitialInterval = TimeSpan.FromMilliseconds(100),
                    MaximumAttempts = maximumAttempts,
                },
            };
            var retried = Workflow.ExecuteActivityAsync(
                (Activities a) => a.HangOnFirstAttemptAsync(), TimeoutOptions("retried", 2));
            var failed = Workflow.ExecuteActivityAsync(
                (Activities a) => a.HangOnFirstAttemptAsync(), TimeoutOptions("failed", 1));
            string failedOutcome;
            try
            {
                failedOutcome = await failed;
            }
            catch (ActivityFailureException e) when (
                e.InnerException is TimeoutFailureException { TimeoutType: TimeoutType.StartToClose })
            {
                failedOutcome = "timed out";
            }
            return new[] { await retried, failedOutcome };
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
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ExampleWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ExampleWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!)
                {
                    // The window is checkpointed at 80% of this
                    TaskTimeout = TimeSpan.FromSeconds(2),
                });

            // With optimistic start, act3 is still running when the window ends, and must reach
            // the server as pending
            await Gate(handle.Id, "act3-started").Task.WaitAsync(TimeSpan.FromSeconds(10));
            await AssertMore.EventuallyAsync(async () =>
            {
                var desc = await handle.DescribeAsync();
                var pending = Assert.Single(desc.RawDescription.PendingActivities);
                Assert.Equal("act3", pending.ActivityId);
            });
            Gate(handle.Id, "act3-release").SetResult();
            Assert.Equal(new[] { "act2", "act1", "act3" }, await handle.GetResultAsync());

            var described = await AssertHistoryAsync(
                handle,
                supported,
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
                (described, expected) =>
                {
                    Assert.Equal(expected, described.Skip(3).Take(10));
                    Assert.Contains("ActivityTaskStarted 13", described);
                    Assert.Contains("ActivityTaskCompleted 13", described);
                });
            Assert.DoesNotContain("WorkflowTaskTimedOut", described);
            await AssertReplaySucceedsAsync<ExampleWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_Delay_AdvancesWorkflowTime()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<TimeWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (TimeWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            var elapsedMs = await handle.GetResultAsync();
            Assert.True(elapsedMs >= 300, $"Workflow time only moved {elapsedMs}ms");

            await AssertHistoryAsync(
                handle,
                supported,
                new[]
                {
                    "WorkflowTaskCompleted",
                    "TimerStarted 1 optimistic",
                    "TimerFired 1 optimistic",
                    "WorkflowExecutionCompleted",
                });
            if (supported)
            {
                // Workflow time after the delay is what the server recorded, so replay matches it
                var events = await FetchEventsAsync(handle);
                var taskStarted = events.Single(e => e.EventType == EventType.WorkflowTaskStarted);
                var fired = events.Single(e => e.EventType == EventType.TimerFired);
                var recordedMs = (fired.TimerFiredEventAttributes.OptimisticResolution.WorkflowTime.ToDateTime() -
                    taskStarted.EventTime.ToDateTime()).TotalMilliseconds;
                Assert.Equal(recordedMs, elapsedMs, 3);
            }
            await AssertReplaySucceedsAsync<TimeWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_ActivityAndTimer_RunInOneWorkflowTask()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ActivityAndTimerWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ActivityAndTimerWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            Assert.Equal("first second", await handle.GetResultAsync());
            await AssertHistoryAsync(
                handle,
                supported,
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
                });
            if (!supported)
            {
                // Each command is a round trip to the server
                var events = await FetchEventsAsync(handle);
                Assert.Equal(
                    new[]
                    {
                        EventType.ActivityTaskScheduled,
                        EventType.TimerStarted,
                        EventType.ActivityTaskScheduled,
                    },
                    events.Select(e => e.EventType).Where(t =>
                        t is EventType.ActivityTaskScheduled or EventType.TimerStarted));
                Assert.Equal(
                    4, events.Count(e => e.EventType == EventType.WorkflowTaskCompleted));
            }
            await AssertReplaySucceedsAsync<ActivityAndTimerWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_OptimisticActivityTimeouts_FilledInLikeServer()
    {
        var supported = await OptimisticStartSupportedAsync();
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
                    new ActivityTimeouts(supported, runTimeout, startToClose, null),
                    activities.Timeouts["optimistic"]);
                Assert.Equal(
                    new ActivityTimeouts(supported, runTimeout, startToClose, startToClose),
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
    public async Task SpeculativeAsync_SequentialBlocks_ShareOneWindow()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<SequentialBlocksWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (SequentialBlocksWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            Assert.Equal("a b c", await handle.GetResultAsync());
            // Each block exits in the activation that enters the next one, so the window goes on
            await AssertHistoryAsync(
                handle,
                supported,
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
                });
            await AssertReplaySucceedsAsync<SequentialBlocksWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_BlockExit_HandsOffRunningActivity()
    {
        var supported = await OptimisticStartSupportedAsync();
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
            await AssertHistoryAsync(
                handle,
                supported,
                new[] { "ActivityTaskScheduled act optimistic", "ActivityTaskCompleted 5" },
                (described, expected) =>
                {
                    Assert.Equal(expected[0], described[4]);
                    Assert.Contains(expected[1], described);
                });
            await AssertReplaySucceedsAsync<ExitWithRunningActivityWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_ActivityFailure_IsRetriedByServer()
    {
        var supported = await OptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<RetryWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (RetryWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("done", await handle.GetResultAsync());
                // The retry is dispatched by the server, so it is never optimistic
                Assert.Equal(new[] { (1, supported), (2, false) }, activities.Attempts);

                var events = await FetchEventsAsync(handle);
                AssertNoOptimisticFlagsUnlessSupported(events, supported);
                var scheduled = Assert.Single(
                    events, e => e.EventType == EventType.ActivityTaskScheduled);
                Assert.Equal(
                    supported, scheduled.ActivityTaskScheduledEventAttributes.OptimisticStart != null);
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
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<SignalWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (SignalWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            // With optimistic start, the activity keeps the window open while the signal arrives
            await Gate(handle.Id, "act-started").Task.WaitAsync(TimeSpan.FromSeconds(10));
            await handle.SignalAsync(wf => wf.SignalAsync());
            if (!supported)
            {
                // Without it, the signal gets a workflow task of its own while the activity runs
                await AssertMore.EventuallyAsync(async () =>
                {
                    var described = (await FetchEventsAsync(handle)).Select(Describe).ToList();
                    Assert.Contains("WorkflowExecutionSignaled", described);
                    Assert.Equal("WorkflowTaskCompleted", described[^1]);
                });
            }
            Gate(handle.Id, "act-release").SetResult();
            // Whether the workflow saw the signal before the activity result
            Assert.Equal(!supported, await handle.GetResultAsync());

            await AssertHistoryAsync(
                handle,
                supported,
                new[] { "ActivityTaskCompleted 5 optimistic", "WorkflowExecutionSignaled" },
                (described, expected) =>
                {
                    var completed = described.IndexOf(expected[0]);
                    var signaled = described.IndexOf(expected[1]);
                    Assert.True(completed >= 0, string.Join("\n", described));
                    Assert.True(signaled > completed, string.Join("\n", described));
                });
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
        var supported = await OptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<CancelWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (CancelWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("cancelled", await handle.GetResultAsync());
                Assert.Equal(
                    new[] { ("act", ActivityCancelReason.CancelRequested) }, activities.Cancels);

                var described = await AssertHistoryAsync(
                    handle,
                    supported,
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
                    });
                Assert.Contains("ActivityTaskCancelRequested", described);
                await AssertReplaySucceedsAsync<CancelWorkflow>(handle);
            },
            activities,
            // Without optimistic start the cancel arrives on a heartbeat response. By default
            // heartbeats go out at 80% of the heartbeat timeout, which a loaded machine can miss.
            options => options.MaxHeartbeatThrottleInterval = TimeSpan.FromMilliseconds(100));
    }

    [Fact]
    public async Task SpeculativeAsync_CancelActivityAndTimerTogether_BothCancelled()
    {
        var supported = await OptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<CancelActivityAndTimerWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (CancelActivityAndTimerWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal(new[] { "cancelled", "cancelled" }, await handle.GetResultAsync());
                Assert.Equal(
                    new[] { ("act", ActivityCancelReason.CancelRequested) }, activities.Cancels);

                var described = await AssertHistoryAsync(
                    handle,
                    supported,
                    new[]
                    {
                        "WorkflowTaskCompleted",
                        "ActivityTaskScheduled act optimistic",
                        "TimerStarted 1 optimistic",
                        "TimerStarted 2 optimistic",
                        "TimerFired 2 optimistic",
                        // The token's callbacks decide the order of these two
                        "ActivityTaskCancelRequested",
                        "TimerCanceled 1",
                        "ActivityTaskStarted 5 optimistic",
                        "ActivityTaskCanceled 5 optimistic",
                        "WorkflowExecutionCompleted",
                    },
                    (described, expected) =>
                    {
                        var actual = described.Skip(3).ToList();
                        Assert.Equal(expected.Take(5), actual.Take(5));
                        Assert.Equal(expected.Skip(5).Take(2), actual.Skip(5).Take(2).OrderBy(d => d));
                        Assert.Equal(expected.Skip(7), actual.Skip(7));
                    });
                Assert.Contains("ActivityTaskCanceled 5", described.Select(d => d.Replace(" optimistic", string.Empty)));
                Assert.Contains("TimerCanceled 1", described);
                await AssertReplaySucceedsAsync<CancelActivityAndTimerWorkflow>(handle);
            },
            activities,
            options => options.MaxHeartbeatThrottleInterval = TimeSpan.FromMilliseconds(100));
    }

    [Fact]
    public async Task SpeculativeAsync_ScheduleAndCancelInSameActivation_DropsActivity()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<ScheduleAndCancelWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (ScheduleAndCancelWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            Assert.Equal(
                new[] { "cancelled", "cancelled", "before", "after" },
                await handle.GetResultAsync());

            var described = await AssertHistoryAsync(
                handle,
                supported,
                new[]
                {
                    "WorkflowTaskCompleted",
                    "ActivityTaskScheduled before optimistic",
                    "TimerStarted 1 optimistic",
                    "ActivityTaskScheduled after optimistic",
                    "TimerStarted 2 optimistic",
                },
                (described, expected) =>
                {
                    // The commands around the dropped one keep the event IDs Core predicted
                    Assert.Equal(expected, described.Skip(3).Take(5));
                    Assert.Equal(
                        new[]
                        {
                            "ActivityTaskCompleted 5 optimistic",
                            "ActivityTaskCompleted 7 optimistic",
                            "TimerFired 1 optimistic",
                            "TimerFired 2 optimistic",
                        },
                        described.Where(d => d.StartsWith("ActivityTaskCompleted", StringComparison.Ordinal) ||
                            d.StartsWith("TimerFired", StringComparison.Ordinal)).OrderBy(d => d));
                    Assert.Equal("WorkflowExecutionCompleted", described[^1]);
                });
            // The cancelled activities never reach the server
            Assert.DoesNotContain(described, d => d.Contains("cancelled", StringComparison.Ordinal));
            Assert.DoesNotContain("ActivityTaskCancelRequested", described);
            await AssertReplaySucceedsAsync<ScheduleAndCancelWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_TimerCancelRacingFiring_NeverRecordsCancelledFiring()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<TimerCancelRaceWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (TimerCancelRaceWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            var fired = await handle.GetResultAsync();
            Assert.Contains(fired, new[] { "1", "2" });
            var cancelled = fired == "1" ? "2" : "1";
            await AssertHistoryAsync(
                handle,
                supported,
                new[]
                {
                    "WorkflowTaskCompleted",
                    "TimerStarted 1 optimistic",
                    "TimerStarted 2 optimistic",
                    $"TimerFired {fired} optimistic",
                    $"TimerCanceled {cancelled}",
                    "WorkflowExecutionCompleted",
                });
            await AssertReplaySucceedsAsync<TimerCancelRaceWorkflow>(handle);
        });
    }

    [Fact]
    public async Task SpeculativeAsync_WorkflowClosesWithRunningActivity_CancelsActivity()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<CloseWithRunningActivityWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (CloseWithRunningActivityWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal("done", await handle.GetResultAsync());
                // Nothing can observe the activity any more, so its execution is cancelled
                await Gate(handle.Id, "act-cancelled").Task.WaitAsync(TimeSpan.FromSeconds(10));

                await AssertHistoryAsync(
                    handle,
                    supported,
                    new[]
                    {
                        "WorkflowTaskCompleted",
                        "ActivityTaskScheduled act optimistic",
                        "TimerStarted 1 optimistic",
                        "TimerFired 1 optimistic",
                        "WorkflowExecutionCompleted",
                    });
                await AssertReplaySucceedsAsync<CloseWithRunningActivityWorkflow>(handle);
            },
            configure: options => options.MaxHeartbeatThrottleInterval = TimeSpan.FromMilliseconds(100));
    }

    [Fact]
    public async Task SpeculativeAsync_HandedOffActivityTimesOut_RetriesOrFailsLikeNormalActivity()
    {
        var supported = await OptimisticStartSupportedAsync();
        var activities = new Activities();
        await ExecuteWorkerAsync<ServerTimeoutWorkflow>(
            async worker =>
            {
                var handle = await Client.StartWorkflowAsync(
                    (ServerTimeoutWorkflow wf) => wf.RunAsync(),
                    new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
                Assert.Equal(new[] { "attempt 2", "timed out" }, await handle.GetResultAsync());
                // The first attempts' executions are cancelled by Core's local timeouts, which
                // wait 5s past the deadline so the server times them out first
                await Task.WhenAll(
                    Gate(handle.Id, "retried-cancelled").Task,
                    Gate(handle.Id, "failed-cancelled").Task).WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(
                    new[] { ("failed", ActivityCancelReason.Timeout), ("retried", ActivityCancelReason.Timeout) },
                    activities.Cancels.OrderBy(c => c.ActivityId));

                var events = await FetchEventsAsync(handle);
                AssertNoOptimisticFlagsUnlessSupported(events, supported);
                var scheduled = events.Where(e => e.EventType == EventType.ActivityTaskScheduled).ToList();
                Assert.Equal(2, scheduled.Count);
                Assert.All(scheduled, e => Assert.Equal(
                    supported, e.ActivityTaskScheduledEventAttributes.OptimisticStart != null));
                var retriedScheduledId = scheduled.Single(
                    e => e.ActivityTaskScheduledEventAttributes.ActivityId == "retried").EventId;
                var retriedStarted = events.Single(e =>
                    e.ActivityTaskStartedEventAttributes?.ScheduledEventId == retriedScheduledId)
                    .ActivityTaskStartedEventAttributes;
                Assert.Equal(2, retriedStarted.Attempt);
                Assert.Equal(
                    TimeoutType.StartToClose,
                    retriedStarted.LastFailure.TimeoutFailureInfo.TimeoutType);
                var timedOut = Assert.Single(
                    events, e => e.EventType == EventType.ActivityTaskTimedOut)
                    .ActivityTaskTimedOutEventAttributes;
                Assert.Equal(
                    TimeoutType.StartToClose, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
                await AssertReplaySucceedsAsync<ServerTimeoutWorkflow>(handle);
            },
            activities);
    }

    [Fact]
    public async Task SpeculativeAsync_TaskOutlivingBlock_IssuesNormalCommands()
    {
        var supported = await OptimisticStartSupportedAsync();
        await ExecuteWorkerAsync<OutlivingTaskWorkflow>(async worker =>
        {
            var handle = await Client.StartWorkflowAsync(
                (OutlivingTaskWorkflow wf) => wf.RunAsync(),
                new($"wf-{Guid.NewGuid()}", worker.Options.TaskQueue!));
            await handle.GetResultAsync();
            await AssertHistoryAsync(
                handle,
                supported,
                new[] { "TimerStarted 1 optimistic", "TimerStarted 2", "TimerFired 2" },
                (described, expected) => Assert.All(expected, e => Assert.Contains(e, described)));
            await AssertReplaySucceedsAsync<OutlivingTaskWorkflow>(handle);
        });
    }

    public record ActivityTimeouts(
        bool Optimistic,
        TimeSpan? ScheduleToClose,
        TimeSpan? StartToClose,
        TimeSpan? Heartbeat);

    private static async Task<string> OutcomeAsync(Task task)
    {
        try
        {
            await task;
            return "completed";
        }
        catch (Exception e) when (TemporalException.IsCanceledException(e))
        {
            return "cancelled";
        }
    }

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
            HistoryEvent.AttributesOneofCase.TimerCanceledEventAttributes =>
                $"{e.EventType} {e.TimerCanceledEventAttributes.TimerId}",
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

    private static void AssertNoOptimisticFlagsUnlessSupported(
        IEnumerable<HistoryEvent> events, bool supported)
    {
        if (!supported)
        {
            Assert.DoesNotContain(events, e => Describe(e).EndsWith(" optimistic", StringComparison.Ordinal));
        }
    }

    /// <summary>
    /// With the capability, run <paramref name="assertSupported" /> on the described history, by
    /// default comparing everything after the first workflow task's started event. Without it,
    /// assert there are no optimistic flags.
    /// </summary>
    private static async Task<List<string>> AssertHistoryAsync(
        WorkflowHandle handle,
        bool supported,
        string[] expectedIfSupported,
        Action<List<string>, string[]>? assertSupported = null)
    {
        var events = await FetchEventsAsync(handle);
        var described = events.Select(Describe).ToList();
        if (supported)
        {
            (assertSupported ?? ((d, e) => Assert.Equal(e, d.Skip(3))))(described, expectedIfSupported);
        }
        AssertNoOptimisticFlagsUnlessSupported(events, supported);
        return described;
    }

    private async Task<bool> OptimisticStartSupportedAsync()
    {
        var resp = await Client.WorkflowService.DescribeNamespaceAsync(
            new() { Namespace = Client.Options.Namespace });
        return resp.NamespaceInfo.Capabilities?.OptimisticStart ?? false;
    }

    private async Task ExecuteWorkerAsync<TWorkflow>(
        Func<TemporalWorker, Task> action,
        Activities? activities = null,
        Action<TemporalWorkerOptions>? configure = null)
    {
        var options = new TemporalWorkerOptions($"tq-{Guid.NewGuid()}").
            AddWorkflow<TWorkflow>().
            AddAllActivities(activities ?? new Activities());
        options.Interceptors = new[] { new XunitExceptionInterceptor() };
        configure?.Invoke(options);
        using var worker = new TemporalWorker(Client, options);
        await worker.ExecuteAsync(() => action(worker));
    }
}
