V41 validation

343 local regression tests passed. Python compile/syntax checks and bash syntax checks passed.
Command comparison against V40: normal range enabled and the new turning-point-only blocker added as true; every other argument value preserved.
New coverage includes one full-size normal-range entry per band visit, failed attempts, pending fills, live visit serialization, optional lower-timeframe trend blockers, all three exits and favorable-streak deferral, four turning-point cloud/MA cases, strict boundaries, completed-prefix causality, past-cloud alignment and persisted physical MA-cross references.
The tests also cover existing strategy behavior, emergency stops, delayed opportunities and second-chance entries.
No Alpaca/Redis-backed real-market backtest was run in this environment.
