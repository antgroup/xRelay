# JSON source provenance

`CJsonObject.cpp`, `CJsonObject.hpp`, `cJSON.c` and `cJSON.h` come from
Bwar/CJsonObject tag `v1.5.1`:
https://github.com/Bwar/CJsonObject/tree/v1.5.1

The tag resolves to commit `5189529075e5992226f19164428114630b0b77c4`
(2021-05-07). The bundled cJSON string parser validates escape and Unicode boundaries.
Line endings and incidental whitespace were also normalized.
The original upstream Git blob IDs are
`dd702137d777569e112c4c6384dcb9a75549b924` (CJsonObject.cpp),
`40fe04700c47fcaa846d03413b2ae1902e8c3c51` (CJsonObject.hpp),
`114746b1769b74f5d8bf1f2555415d6583146d0b` (cJSON.c), and
`717a748e321d780d1e61f73307a4c4bfcda4b2f5` (cJSON.h).

`LICENSE.CJsonObject` is identical to the tag's `LICENSE` (Git blob
`e94a6c89d51a01f5299ad9c372cf74eda84d1774`). Keep the Bwar MIT license
and the Dave Gamble MIT notices in the bundled cJSON files when distributing
these sources. This library is Bwar's modified cJSON variant; it is not a copy
of the current DaveGamble/cJSON release.

The previous Relay-modified copy has been replaced. Update this inventory and
repeat the build and behavior checks if the pinned upstream revision changes.
