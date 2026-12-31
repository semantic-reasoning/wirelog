# K3 whole-call scalar bounds

These are the executed expressions for the two histories in
[the source ledger](K3_SOURCE_RETURN.md#whole-call-expression-bounds).
Run the two static Clang diagnostics there and select lines with field
three equal to `UPPER`. In each line the history, index, tag and API
precede the numeric fields in table order. Compare both configurations
separately. Thread wrapper work can differ even when the peaks agree.

Work bounds the full call, including all retry turns. Replay is extra
padding for interval bounds. Spans count matched accesses plus final
return. Peak is the largest padded span and Wide counts spans whose
upper exceeds 256. Occurrences count same-owner observation and terminal
intervals. Gross is the largest such interval before assigning work among
overlapping owners. It can include complete nested attempts.

## Ordinary

| # | API | Spans | Work C11 | Work POSIX | Replay | Peak | Wide | Occurrences | Gross C11 | Gross POSIX |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | create_with_options | 111 | 25866 | 25883 | 2949 | 577 | 58 | 112 | 803 | 804 |
| 2 | step | 1625321 | 304316709 | 304321692 | 60245795 | 762 | 498067 | 1646091 | 60269903 | 60270901 |
| 3 | step | 1 | 256 | 256 | 0 | 256 | 0 | 0 | 0 | 0 |
| 4 | snapshot | 199 | 30635 | 30635 | 6352 | 605 | 43 | 204 | 1849 | 1849 |
| 5 | step | 1871738 | 347913072 | 347918087 | 69053822 | 762 | 547498 | 1893360 | 63074708 | 63075754 |
| 6 | step | 1 | 256 | 256 | 0 | 256 | 0 | 0 | 0 | 0 |
| 7 | snapshot | 190 | 29234 | 29234 | 6058 | 605 | 41 | 195 | 1849 | 1849 |
| 8 | step | 2102872 | 390322342 | 390328269 | 77602911 | 762 | 612095 | 2128268 | 63030159 | 63031205 |
| 9 | step | 1 | 256 | 256 | 0 | 256 | 0 | 0 | 0 | 0 |
| 10 | snapshot | 199 | 30635 | 30635 | 6352 | 605 | 43 | 204 | 1849 | 1849 |
| 11 | try_destroy | 238 | 53120 | 53120 | 6061 | 650 | 94 | 250 | 650 | 650 |
| 12 | create_with_options | 111 | 25866 | 25883 | 2949 | 577 | 58 | 112 | 803 | 804 |
| 13 | snapshot | 901012 | 174359116 | 174364100 | 35045482 | 762 | 326287 | 916155 | 45072768 | 45073766 |
| 14 | step | 294 | 73529 | 73529 | 9172 | 614 | 188 | 295 | 1146 | 1146 |
| 15 | snapshot | 199 | 30635 | 30635 | 6352 | 605 | 43 | 204 | 1849 | 1849 |
| 16 | snapshot | 954657 | 185261440 | 185266440 | 37131271 | 762 | 347215 | 970124 | 46398413 | 46399443 |
| 17 | step | 294 | 73544 | 73544 | 9172 | 614 | 188 | 295 | 1146 | 1146 |
| 18 | snapshot | 190 | 29234 | 29234 | 6058 | 605 | 41 | 195 | 1849 | 1849 |
| 19 | snapshot | 957742 | 185825520 | 185830536 | 37247022 | 762 | 348178 | 973257 | 46398394 | 46399424 |
| 20 | step | 294 | 73544 | 73544 | 9172 | 614 | 188 | 295 | 1146 | 1146 |
| 21 | snapshot | 199 | 30635 | 30635 | 6352 | 605 | 43 | 204 | 1849 | 1849 |
| 22 | try_destroy | 4667 | 907594 | 907594 | 158285 | 655 | 1422 | 4739 | 1089 | 1089 |

## Batch

| # | API | Spans | Work C11 | Work POSIX | Replay | Peak | Wide | Occurrences | Gross C11 | Gross POSIX |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | create_with_options | 158 | 36849 | 36866 | 4192 | 601 | 76 | 159 | 803 | 804 |
| 2 | step | 5191528 | 928006028 | 928031253 | 179418289 | 681 | 1217945 | 5277343 | 811938919 | 811959573 |
| 3 | step | 237 | 70922 | 70922 | 7853 | 662 | 187 | 237 | 662 | 662 |
| 4 | snapshot | 296 | 55389 | 55390 | 9395 | 698 | 89 | 311 | 34845 | 34845 |
| 5 | step | 4092483 | 731695071 | 731712808 | 140792781 | 681 | 946888 | 4154293 | 524438016 | 524451206 |
| 6 | step | 237 | 70937 | 70937 | 7853 | 662 | 187 | 237 | 662 | 662 |
| 7 | snapshot | 287 | 53988 | 53989 | 9101 | 698 | 87 | 302 | 33150 | 33150 |
| 8 | step | 5338556 | 954763543 | 954788816 | 184323295 | 681 | 1247692 | 5425065 | 814573399 | 814594101 |
| 9 | step | 237 | 70937 | 70937 | 7853 | 662 | 187 | 237 | 662 | 662 |
| 10 | snapshot | 296 | 55389 | 55390 | 9395 | 698 | 89 | 311 | 34845 | 34845 |
| 11 | try_destroy | 218 | 47919 | 47919 | 5598 | 650 | 85 | 230 | 650 | 650 |
| 12 | create_with_options | 158 | 36849 | 36866 | 4192 | 601 | 76 | 159 | 803 | 804 |
| 13 | snapshot | 2793864 | 576179402 | 576204613 | 106103650 | 729 | 1152365 | 2878284 | 559194250 | 559214904 |
| 14 | step | 402 | 102900 | 102901 | 12868 | 647 | 239 | 408 | 3025 | 3026 |
| 15 | snapshot | 296 | 55305 | 55306 | 9395 | 689 | 89 | 311 | 34845 | 34845 |
| 16 | snapshot | 2010385 | 415150547 | 415168246 | 76336253 | 729 | 828917 | 2070273 | 358693056 | 358706222 |
| 17 | step | 402 | 102915 | 102916 | 12868 | 647 | 239 | 408 | 3025 | 3026 |
| 18 | snapshot | 287 | 53904 | 53905 | 9101 | 689 | 87 | 302 | 33150 | 33150 |
| 19 | snapshot | 2840684 | 586278001 | 586303260 | 107897497 | 729 | 1170835 | 2925772 | 560699004 | 560719706 |
| 20 | step | 402 | 102915 | 102916 | 12868 | 647 | 239 | 408 | 3025 | 3026 |
| 21 | snapshot | 296 | 55305 | 55306 | 9395 | 689 | 89 | 311 | 34845 | 34845 |
| 22 | try_destroy | 4647 | 902176 | 902176 | 157822 | 655 | 1413 | 4719 | 1089 | 1089 |
