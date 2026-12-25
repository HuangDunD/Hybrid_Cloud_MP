#pragma once
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>
#include "mvcc/protocol.h"
#include "common.h"

namespace undo {
constexpr uint32_t kFormat = 3; // Numeric transaction IDs; regenerate old undo pages/records.
enum class PageKind : uint32_t { Undo = 1 };
struct PageKey {
    PageKind kind = PageKind::Undo;
    std::string epoch;
    uint32_t writer = 0;
    uint32_t number = 0;
    uint64_t generation = 1;
    auto Key() const { return std::tie(kind, epoch, writer, number, generation); }
    bool operator==(const PageKey& x) const { return Key() == x.Key(); }
    bool operator<(const PageKey& x) const { return Key() < x.Key(); }
};
struct Ref {
    PageKey page;
    uint32_t slot = 0;
    uint32_t generation = 1;
    uint64_t lsn = 0;  // target page's WAL stream is (page.epoch, page.writer)
    bool empty() const { return lsn == 0; }
    bool operator==(const Ref& x) const {
        return page == x.page && slot == x.slot && generation == x.generation && lsn == x.lsn;
    }
};
struct RowId {
    uint32_t table = 0;
    uint32_t page = 0;
    uint32_t slot = 0;
    uint64_t key = 0;
    bool operator==(const RowId& x) const {
        return table == x.table && page == x.page && slot == x.slot && key == x.key;
    }
};
// Explicit, portable logical row format. No DataItem, locks, queues or pointers.
// Translated to/from the fixed MVC3 main-row fields.
struct RowImage {
    RowId id;
    mvcc::Version version;
    Ref previous;
    std::string value;
};
struct ValueDelta {
    uint32_t length;  // size of both the original and successor values
    uint32_t offset;
    uint32_t successor_crc;
};
// Transient result for one before/after pair. Undo and main-row redo have
// different span thresholds, so a full undo image can still yield a redo span.
struct ValueChange {
    std::pair<size_t, size_t> span;
    uint32_t length;
    std::optional<uint32_t> successor_crc;  // Only delta undo needs this before main-row redo.
};
struct Record {
    uint64_t sequence = 0;  // increasing in this transaction's writer subsegment
    Ref previous_txn;
    RowImage old;  // With a delta, value contains the original bytes of the changed span.
    std::optional<ValueDelta> delta;
    // Replaying an old append must reproduce its exact record bytes.
    bool fixed_refs_on_disk = false;
    // Copy only the bytes that the undo record must own.
    std::optional<ValueChange> SetOldValue(std::string_view value,
                                           std::optional<std::string_view> successor);
    std::optional<ValueChange> CompactFor(std::string_view successor);
    void CheckSuccessor(std::string_view successor,
                        std::optional<uint32_t> verified_crc = std::nullopt) const;
    RowImage RestorePrevious(const RowImage& successor, const Ref& ref) const;
};
constexpr uint32_t kSharedPageFormat = 5;
constexpr size_t kKeyBytes = 40;
constexpr size_t kRefBytes = kKeyBytes + 4 + 4 + 8;
constexpr size_t kTxnBytes = 4 + 8;
constexpr size_t kRowFixedBytes = 4 + 20 + 2 + kTxnBytes + kRefBytes + 4;
constexpr size_t kRecordFixedBytes = 8 + kRefBytes + kRowFixedBytes;
constexpr size_t kPageHeaderBytes = 128;
constexpr size_t kEntryBytes = 32;
// Preserve the existing page layout and maximum row size. Old page checksums are ignored.
constexpr size_t kReservedTailBytes = 8;
constexpr size_t kMaxValueBytes =
    PAGE_SIZE - kPageHeaderBytes - kReservedTailBytes - kEntryBytes - kRecordFixedBytes;
using PageBytes = std::array<char, PAGE_SIZE>;

void Validate(const PageKey& key);
// Non-fatal structural check used by durable PREPARED validation.
bool ValidRefBytes(std::string_view bytes);
void Validate(const Ref& ref);
void Validate(const mvcc::TxnId& id);
std::string EncodeRef(const Ref& ref);
void EncodeRefTo(const Ref& ref, std::array<char, kRefBytes>& dest);
Ref DecodeRef(std::string_view bytes);
std::string EncodeKey(const PageKey& key);
PageKey DecodeKey(std::string_view bytes);
std::string EncodeTxn(const mvcc::TxnId& id);
mvcc::TxnId DecodeTxn(std::string_view bytes);
// Offset and length of the smallest single span covering all differences.
std::pair<size_t, size_t> ChangedSpan(std::string_view before, std::string_view after);
// Check the logical row's encoding constraints without copying its value or allocating wire bytes.
void ValidateRow(const RowImage& row);
std::string EncodeRow(const RowImage& row);
RowImage DecodeRow(std::string_view bytes);
// Validate the same fields as EncodeRecord without allocating the wire image.
size_t EncodedRecordSize(const Record& record);
std::string EncodeRecord(const Record& record);
Record DecodeRecord(std::string_view bytes);
std::string SpaceFile(const PageKey& key);
// Stable address in UNDO_TABLE_ID. No slot/page reuse in this format epoch.
page_id_t PageNumber(const PageKey& key);
PageKey PageIdentity(const std::string& epoch, page_id_t number);
uint64_t Checksum(std::string_view bytes);

struct Header {
    PageKey key;
    mvcc::TxnId segment; // Legacy page owner, or owner of slot zero on a shared page.
    uint64_t init_lsn = 0;
    uint64_t lsn = 0;
    uint64_t seal_lsn = 0;
    uint64_t seal_previous = 0;
    uint32_t used = kPageHeaderBytes;
    uint32_t count = 0;
    bool shared = false; // Per-slot transaction identity after slot zero.
};
// Only for a writer's newly allocated, still-appendable pages. The exact
// installed image travels with the cursor across workers, never across boots.
class AppendPage {
public:
    explicit AppendPage(PageKey key);
    const Header& header() const { return header_; }
    const PageBytes& image() const { return image_; }
    bool Fits(size_t record_bytes) const;
    void Apply(const mvcc::TxnId&, const Record&, uint32_t slot, uint64_t previous, uint64_t lsn);

private:
    struct Slot { mvcc::TxnId owner; uint64_t lsn, sequence; };
    Header header_;
    PageBytes image_{};
    std::vector<Slot> slots_;
};
Header Inspect(const PageBytes& bytes);
PageBytes Initialize(const PageKey& key, const mvcc::TxnId& segment, uint64_t lsn, bool shared = false);
bool Fits(const PageBytes& page, const Record& record);
// Apply only while holding X permission. Replay uses these same bounded codecs.
void Append(PageBytes& page, uint32_t slot, const Record& record, uint64_t previous, uint64_t lsn,
            const mvcc::TxnId* owner = nullptr);
void Seal(PageBytes& page, uint64_t previous, uint64_t lsn);
Record ReadRecord(const PageBytes& bytes, const Ref& ref, const mvcc::TxnId* owner = nullptr);
Record Read(const PageBytes& bytes, const Ref& ref, const RowId& expected, const mvcc::TxnId* owner = nullptr);
void CheckInitializeReplay(const PageBytes& page, uint64_t lsn);
void CheckAppendReplay(const PageBytes& page, uint32_t slot, const Record& record, uint64_t previous,
                       uint64_t lsn, const mvcc::TxnId* owner = nullptr);
}  // namespace undo
