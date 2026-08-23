# Data Quality Analysis

## Dataset

| Metric | Value |
|---|---:|
| Total Records | 100,000 |
| PASS Records | 79,312 |
| FAIL Records | 20,688 |
| Quality Rate | 79.31% |
| Total Quality Violations | 26,963 |

## Quality Rule Violations

| Rule | Violations | Failure Rate |
|---|---:|---:|
| `Q15_ORDER_TOTAL_MISMATCH` | 3,122 | 3.12% |
| `Q04_INVALID_ORDER_DATE` | 2,999 | 3.00% |
| `Q05_INVALID_EMAIL` | 2,498 | 2.50% |
| `Q08_INVALID_CURRENCY` | 1,831 | 1.83% |
| `Q02_INVALID_ORDER_ID` | 1,794 | 1.79% |
| `Q01_MISSING_CUSTOMER_ID` | 1,411 | 1.41% |
| `Q09_INVALID_ITEMS_JSON` | 1,338 | 1.34% |
| `Q03_DUPLICATE_ORDER_ID` | 1,333 | 1.33% |
| `Q07_INVALID_NUMERIC_PAYMENT_AMOUNT` | 1,146 | 1.15% |
| `Q02_ORDER_ID_WHITESPACE` | 1,097 | 1.10% |
| `Q07_INVALID_NUMERIC_DELIVERY_COST` | 1,080 | 1.08% |
| `Q10_ITEM_0_MISSING_SKU` | 740 | 0.74% |
| `Q01_MISSING_ORDER_ID` | 721 | 0.72% |
| `Q08_INVALID_STATUS` | 718 | 0.72% |
| `Q06_INVALID_PHONE` | 707 | 0.71% |
| `Q12_INVALID_UNIT_PRICE_0` | 683 | 0.68% |
| `Q13_INVALID_ITEM_TOTAL_0` | 683 | 0.68% |
| `Q09_EMPTY_ITEMS` | 677 | 0.68% |
| `Q07_INVALID_NUMERIC_TOTAL_AMOUNT` | 674 | 0.67% |
| `Q11_INVALID_QTY_0` | 674 | 0.67% |
| `Q14_ITEM_CALCULATION_MISMATCH_0` | 674 | 0.67% |
| `Q08_INVALID_PAYMENT_STATUS` | 363 | 0.36% |

## Interpretation

- 79,312 records passed all active quality rules.
- 20,688 records failed at least one quality rule.
- Overall quality rate: **79.31%**.
- The dataset contains 26,963 rule violations across the analyzed records.

## Notes

- A record can have more than one quality violation.
- Therefore, total violations can be greater than FAIL records.
- Raw data is not modified by this analysis.
- The quality rules are applied before downstream ELT/incremental processing.
