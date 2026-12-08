# Java and C++ credit parity: local evidence

Both compiled with warnings as errors and executed against an independent Python arbitrary-precision oracle: 19,688 histories and 78,782 transitions per SDK, 157,564 total comparisons. Histories exhaust all four-operation histories for windows 0..2, with 9 operations per step, plus five unsigned boundary histories. Signed Java ACK comparison and omitted C++ overflow guard mutants each compiled and were rejected at mismatching output; restored implementations re-executed successfully. Exact local Git blob hashes:

- sdk/java/src/main/java/org/attolang/proxy/Credit.java: 1686ca6efe93ce884d5ed4b0aa4952c6a24fe30b
- sdk/cpp/include/atto/credit.hpp: df88e3022c60340ad05490d421ad393af04b6914
- sdk/java/src/test/java/org/attolang/proxy/CreditProbe.java: 640c50d4e0dd04e348884c46ddf74587be32bad6
- sdk/cpp/tests/credit_probe.cpp: c4f580a5b7c23d50d775a0b0f95cdda76c73fb31
- conformance/integration/credit_matrix.py: c2cc11ca83e82ce79e4cf9ddb13f253a9646d777

These are serialized SDK comparisons, not compiler/runtime, authentication, concurrency, or hosted CI receipts.
