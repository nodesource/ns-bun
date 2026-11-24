#include "root.h"
#include "BunClientData.h"
#include "BunJSCEventLoop.h"
#include "ZigGlobalObject.h"
#include "libusockets.h"

#include <atomic>

#include <JavaScriptCore/VM.h>
#include <JavaScriptCore/Heap.h>

// Rust-side `AtomicI32` static (src/jsc/VirtualMachine.rs). Same layout as a plain
// int32_t, but Rust writes it (env parsing) while this thread reads it, so read
// it as an atomic rather than through a plain `int`.
extern "C" std::atomic<int32_t> Bun__defaultRemainingRunsUntilSkipReleaseAccess;

extern "C" void Bun__JSC_acquireHeapAccessAfterWait(JSC::VM* _Nonnull vm)
{
    vm->heap.acquireAccess();
}

// `releasedHeapAccess` is set when this gave up
// heap access for the wait, in which case Bun__JSC_acquireHeapAccessAfterWait must run before anything touches the JS
// heap. It does that while an idle collection GarbageCollectionController requested is unfinished
// (JSVMClientData::idleCollectionsPending): a requested collection only advances at this thread's safepoints while this
// thread holds the collector's conn, and a parked thread has none; without access, the conn goes to the collector thread,
// which finishes the collection while this one sleeps.
extern "C" void Bun__JSC_onBeforeWait(JSC::VM* _Nonnull vm, int* _Nonnull releasedHeapAccess)
{
    ASSERT(vm);
    const bool previouslyHadAccess = vm->heap.hasAccess();
    // sanity check for debug builds to ensure we're not doing a
    // use-after-free here
    ASSERT(vm->refCount() > 0);
    if (previouslyHadAccess) {

        // Releasing heap access is a balance between:
        // 1. CPU usage
        // 2. Memory usage
        //
        // Not releasing heap access causes benchmarks like
        // https://github.com/oven-sh/bun/pull/14885 to regress due to
        // finalizers not being called quickly enough.
        //
        // Releasing heap access too often causes high idle CPU usage.
        //
        // For the following code:
        // ```
        // setTimeout(() => {}, 10 * 1000)
        // ```
        //
        // command time -v when with defaultRemainingRunsUntilSkipReleaseAccess = 0:
        //
        //   Involuntary context switches: 605
        //
        // command time -v when with defaultRemainingRunsUntilSkipReleaseAccess = 5:
        //
        //   Involuntary context switches: 350
        //
        // command time -v when with defaultRemainingRunsUntilSkipReleaseAccess = 10:
        //
        //   Involuntary context switches: 241
        //
        // Also comapre the #14885 benchmark with different values.
        //
        // The idea here is if you entered JS "recently", running any
        // finalizers that might've been waiting to be run is a good idea.
        // But if you haven't, like if the process is just waiting on I/O
        // then don't bother.
        const int defaultRemainingRunsUntilSkipReleaseAccess = Bun__defaultRemainingRunsUntilSkipReleaseAccess.load(std::memory_order_relaxed);

        static thread_local int remainingRunsUntilSkipReleaseAccess = 0;

        // Note: usage of `didEnterVM` in JSC::VM conflicts with Options::validateDFGClobberize
        // We don't need to use that option, so it should be fine.
        if (vm->didEnterVM) {
            vm->didEnterVM = false;
            remainingRunsUntilSkipReleaseAccess = defaultRemainingRunsUntilSkipReleaseAccess;
        }

        if (remainingRunsUntilSkipReleaseAccess-- > 0) {
            // Constellation:
            // > If you are not moving a VM to the different thread, then you can aquire the access and do not need to release
            vm->heap.stopIfNecessary();
            vm->didEnterVM = false;
        }
    }
    if (previouslyHadAccess && WebCore::clientData(*vm)->idleCollectionsPending.load()) {
        // If the collector handed the conn back for a stop-the-world phase while this thread was awake, run that phase
        // now rather than at the next time JS happens to run; then park without access so the rest goes on without us.
        vm->heap.stopIfNecessary();
        vm->heap.releaseAccess();
        *releasedHeapAccess = 1;
    }
}

extern "C" uint64_t Bun__readOriginTimer(void*);

namespace Bun {

// perf_hooks' `nodeTiming.loopStart` and `nodeTiming.idleTime`.
JSC_DEFINE_HOST_FUNCTION(jsFunctionEventLoopTiming, (JSC::JSGlobalObject * globalObject, JSC::CallFrame*))
{
    auto& vm = globalObject->vm();
    auto scope = DECLARE_THROW_SCOPE(vm);
    auto* timing = us_loop_timing_of_current_thread();
    double loopStart = -1;
    if (uint64_t start = timing->start_ns) {
        uint64_t now = us_loop_timing_now_ns();
        uint64_t sinceOrigin = Bun__readOriginTimer(defaultGlobalObject(globalObject)->bunVM());
        loopStart = (static_cast<double>(start) - (static_cast<double>(now) - static_cast<double>(sinceOrigin))) / 1e6;
    }
    JSC::MarkedArgumentBuffer values;
    values.append(JSC::jsNumber(loopStart));
    values.append(JSC::jsNumber(timing->idle_ns / 1e6));
    RELEASE_AND_RETURN(scope, JSC::JSValue::encode(JSC::constructArray(globalObject, static_cast<JSC::ArrayAllocationProfile*>(nullptr), values)));
}

}
