OTP 29, Elixir 1.20.4, aarch64-apple-darwin, N = 12

| ops | get x1 | put x1 | get xN | 95/5 xN | 50/50 xN | put xN | new keys x1 | new keys xN |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ets | 9174 | 7034 | 37340 | 30507 | 25844 | 23477 | 2491 | 6034 |
| malla_lru | 2317 | 1566 | 13661 | 14601 | 9092 | 6350 | 845 | 1520 |
| malla_lru quiet | 3952 | 1624 | 21725 | 18245 | 9749 | 6619 | 840 | 1467 |
| malla_lru strict | 2393 | 1560 | 11814 | 11047 | 8222 | 6473 | 812 | 1436 |
| malla_lru sampled | 2276 | 1564 | 13326 | 13963 | 8840 | 6355 | 1099 | 4411 |
| cachex | 3430 | 3008 | 17455 | 13925 | 6148 | 5182 | 1493 | 2841 |
| cachex stats | 1008 | 1098 | 1004 | 1154 | 1187 | 1341 | 844 | 1373 |
| cachex lru | 322 | 2691 | 219 | 246 | 466 | 5875 | 1318 | 2939 |
| nebulex | 1103 | 937 | 3561 | 3514 | 3397 | 3319 | 660 | 1953 |
| nebulex quiet | 2056 | 1574 | 8445 | 8300 | 5499 | 4626 | 1026 | 2011 |
| con_cache | 2854 | 310 | 4947 | 731 | 184 | 141 | 219 | 140 |

| hits | hit rate % | mean entries |
| --- | ---: | ---: |
| ideal lru | 51.5 | 5000 |
| malla_lru | 51.4 | 5464 |
| malla_lru sampled | 52.2 | 5479 |
| malla_lru two_hit | 58.9 | 5055 |
| cachex | 51.9 | 7112 |
| cachex lru | 55.2 | 6873 |
| nebulex | 57.1 | 8000 |

| scans | hit rate % | mean entries |
| --- | ---: | ---: |
| ideal lru | 38.0 | 5000 |
| malla_lru | 37.9 | 5478 |
| malla_lru sampled | 38.5 | 5482 |
| malla_lru two_hit | 45.9 | 4627 |
| cachex | 38.2 | 7818 |
| cachex lru | 41.5 | 7580 |
| nebulex | 43.9 | 9667 |

| limit | writers | puts/s | entries, second by second |
| --- | ---: | ---: | ---: |
| malla_lru | 12 | 384758 | 11018 11002 10891 11060 11113 10882 |
| malla_lru sampled | 12 | 245993 | 11083 11062 10521 11288 11038 11010 |
| cachex | 12 | 2614915 | 3391865 5714310 8342086 10995655 13438306 15689489 |
| nebulex | 12 | 1880181 | 2705485 4425444 3501346 5200643 4038392 5616839 |

| groups | 50,000 entries | 500,000 entries |
| --- | ---: | ---: |
| malla_lru | 0.94 | 0.94 |
| cachex | 4.37 | 85.03 |
| nebulex | 7.62 | 124.12 |
| ets | 4.21 | 50.7 |

| herd | median ms | loads |
| --- | ---: | ---: |
| malla_lru | 22.8 | 1 |
| cachex | 25.8 | 1 |
| nebulex | 22.9 | 100 |
| con_cache | 24.1 | 1 |

