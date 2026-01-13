### Derived fields (duration, speed, tip %)

| Variant | Best time (s) | Speedup |
|---|---:|---:|
| Python UDF, row at a time | 63.8 | 1.0x |
| built-in Spark expressions | 0.8 | 79.7x |

### Full pipeline (quality report + 5 reports)

| Variant | Best time (s) | Speedup |
|---|---:|---:|
| baseline: shuffle join, no cache | 188.6 | 1.0x |
| + broadcast join for zones | 66.1 | 2.9x |
| + cache cleaned trips | 83.8 | 2.3x |

### Environment

- trips: 41169720
- files: 12
- runs_per_variant: 3
- spark: 4.3.0
- java: openjdk version "25.0.3" 2026-04-21 LTS
- python: 3.13.14
- os: Windows-11-10.0.26200-SP0
- logical_cores: 16
- driver_memory: 6g
