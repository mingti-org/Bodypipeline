# Ordinary inference and RLT VLA

Both entry points use `enactive.inference.manipulation.core.PolicyInferenceCore` for engine selection, checkpoint input preparation, forward inference, and physical action decoding. RLT no longer executes the native feature extractor's reference chunk as its VLA output. Actor execution and native frozen training features remain distinct from VLA inference.

The Client copies its selected compute engine and deployment-owned PhyAI command into the RLT job's `vla_runtime`, including when resuming an older snapshot. Worker readiness reports the actual engine and `shared_vla_v1`; an explicit PhyAI request cannot silently become native. Runtime engine selection does not change the replay/Actor checkpoint contract. Unsupported model architectures continue to fail explicitly, or report native fallback in Auto mode.

Training RTC history belongs to the live episode. Warmup Stage 2 start/end only changes recording scope at the existing cycle boundary; neither rebuilds the inference core nor clears the previous chunk. Actor and DAgger ownership changes retain their explicit handoff behavior. Real execution receipts, measured human feedback, post-stop source annotation, and deferred replay validation remain authoritative.

Inference errors return through the response channel. Dead-worker response waits and blocked PhyAI pipe writes have deadlines; task cleanup releases the owned executor. Preparation failures always clear the pending UI state even if the cancellation request itself fails. Engine switches also close an idle resident RLT worker when the ordinary model has already disappeared. Existing status polling and stale-response protection remain in use.

Validation uses isolated model-only requests and simulated robot execution; it does not move hardware. Two different checkpoint directories were checked with native and PhyAI engines and consecutive Training RTC requests. Ordinary handler and RLT VLA outputs matched for identical inputs, prefix state and seeds. Physical task success still depends on an operator-run trial.
