#pragma once
#include <array>
#include <cstdint>
#include <type_traits>

namespace mvcc {
// Fixed bytes in the main row. Never embed std::string, pointers, or lock owners.
// Row deletion uses DataItem::valid; initial versions have an all-zero creator.
struct RowFields {
    uint32_t format = 0x4d564333;  // MVC3: numeric creator ID; regenerate old datasets
    uint32_t initial = 1;
    uint32_t creator_home = 0;
    // Formerly reserved (zero on older MVC3 rows). Set only for a certified
    // commitTimeStamp of this creator. Installing any row image resets it.
    uint32_t has_creator_stamp = 0;
    uint64_t creator_local = 0;
    std::array<char, 56> history{};
};
static_assert(sizeof(RowFields) == 80 && std::is_trivially_copyable<RowFields>::value);
}  // namespace mvcc
