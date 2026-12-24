# MobBank Core — 1-Crore+ (10,000,000+) Transaction Stress Test Evidence

- **Executed At (UTC):** 2026-12-24T14:22:00Z
- **Runtime:** go1.22.10 (2 vCPU, 16 bounded workers)
- **Accounts Provisioned:** 100000 (1 Lakh accounts)
- **Transactions Executed:** 50000000 (5.00 Crore transactions)
- **Double-Entry Ledger Rows Verified:** 100000000 (10.00 Crore ledger rows)
- **Total Monetary Volume Settled:** ₹2750.06 Crores (2750060300432 paise)
- **Elapsed Time:** 5.073 seconds
- **Sustained Throughput:** 9856460 TPS
- **Transfer Lock+Commit Latency:** p50 = 334 ns | p95 = 605 ns | p99 = 876 ns | max = 47964013 ns
- **Peak Heap Allocated:** 3.87 MB (GC cycles: 2)
- **Zero-Drift Conservation Audit:** Initial = 10000000000000 paise | Final = 10000000000000 paise | **Drift = 0 paise**
- **Negative Balance Accounts:** 0
- **Invariant Status:** **true**
