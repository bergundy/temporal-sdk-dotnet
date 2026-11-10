using System;
using System.Threading;

namespace Temporalio.Workflows
{
    /// <summary>
    /// Scope of one <see cref="Workflow.SpeculativeAsync(Func{System.Threading.Tasks.Task})" />
    /// block.
    /// </summary>
    /// <remarks>
    /// The current scope is stored in an <see cref="AsyncLocal{T}" /> so tasks started inside the
    /// block inherit it. It is an object with an exit flag rather than a bool because those tasks
    /// can outlive the block, and they must stop issuing speculative commands once it exits.
    /// </remarks>
    internal sealed class SpeculativeScope : IDisposable
    {
        private static readonly AsyncLocal<SpeculativeScope?> Current = new();

        private readonly SpeculativeScope? parent;
        private readonly Action onExit;
        private bool exited;

        private SpeculativeScope(SpeculativeScope? parent, Action onExit)
        {
            this.parent = parent;
            this.onExit = onExit;
        }

        /// <summary>
        /// Gets a value indicating whether commands issued from the current asynchronous flow
        /// are inside an active speculative block.
        /// </summary>
        internal static bool ActiveInCurrentFlow => Current.Value?.Active ?? false;

        // Work started inside a nested block that outlives it is still inside the enclosing block.
        private bool Active => !exited || (parent?.Active ?? false);

        /// <summary>
        /// Exit the scope, deactivating it for any work started inside it that is still running.
        /// </summary>
        public void Dispose()
        {
            if (!exited)
            {
                exited = true;
                onExit();
            }
        }

        /// <summary>
        /// Enter a new scope in the current asynchronous flow. Callers must do this from an async
        /// method, whose completion restores the caller's flow to the previous scope.
        /// </summary>
        /// <param name="onExit">Called once when the scope is disposed.</param>
        /// <returns>The scope. Dispose it when the block exits.</returns>
        internal static SpeculativeScope Enter(Action onExit)
        {
            var scope = new SpeculativeScope(Current.Value, onExit);
            Current.Value = scope;
            return scope;
        }
    }
}
