#include "undo/format.h"
#include <algorithm>
#include <cstring>
#include <limits>
#include <butil/logging.h>
#include <butil/crc32c.h>

namespace undo {
namespace {
constexpr uint64_t kFnvPrime = 1099511628211ULL;
constexpr uint32_t kPageMagic = 0x554e4431;
constexpr uint32_t kDeltaFormat = 2;
constexpr size_t kDeltaHeaderBytes = 4 * sizeof(uint32_t);
// A legacy previous_txn begins with page kind 0 (null) or 1 (undo).
constexpr uint8_t kCompactRefs = 0x80, kTxnRefPresent = 1, kRowRefPresent = 2;
constexpr size_t kMinRecordBytes = kRecordFixedBytes - 2 * kRefBytes + 1;
void ValidateDelta(const Record& r) {
    const auto& d = *r.delta;
    CHECK(d.length <= kMaxValueBytes && d.offset <= d.length &&
          r.old.value.size() <= d.length - d.offset &&
          r.old.value.size() + kDeltaHeaderBytes < d.length);
}
constexpr uint32_t kEntryComplete = 0x554e444f;
// These widths belong to the persisted format. Comparing a fixed zero image
// avoids allocating a temporary string for each null reference or epoch.
template<size_t N> constexpr std::array<char, N> kZeros{};
template<size_t N> constexpr std::string_view ZeroBytes() {
    return {kZeros<N>.data(), N};
}
template<class Sink>
void PutKey(Sink& e, const PageKey& k) {
    Validate(k);
    e.U(uint32_t(k.kind), 4);
    e.Raw(k.epoch);
    e.U(k.writer, 4);
    e.U(k.number, 4);
    e.U(k.generation, 8);
    e.U(0, 4);
}
template<class Sink>
void PutTxn(Sink& e, const mvcc::TxnId& id) {
    Validate(id);
    e.U(id.home, 4);
    e.U(id.local, 8);
}
class Encoder {
public:
    std::string bytes;
    void Key(const PageKey& key) { PutKey(*this, key); }
    void Txn(const mvcc::TxnId& txn) { PutTxn(*this, txn); }
    void U(uint64_t value, size_t n) {
        char field[sizeof(value)];
        CHECK(n <= sizeof(field));
        for (size_t i = 0; i < n; ++i) field[i] = char(value >> (8 * i));
        bytes.append(field, n);
    }
    void Raw(std::string_view value) { bytes.append(value.data(), value.size()); }
};
// Writes only to the private scratch image, never directly to a shared frame.
struct PageEncoder {
    char* data;
    size_t capacity;
    size_t size = 0;
    void U(uint64_t value, size_t n) {
        CHECK(n <= sizeof(value) && n <= capacity - size);
        for (size_t i = 0; i < n; ++i) data[size + i] = char(value >> (8 * i));
        size += n;
    }
    void Raw(std::string_view value) {
        CHECK(value.size() <= capacity - size);
        std::memcpy(data + size, value.data(), value.size());
        size += value.size();
    }
    void Key(const PageKey& key) { PutKey(*this, key); }
    void Txn(const mvcc::TxnId& txn) { PutTxn(*this, txn); }
};
// Run the same field traversal for length-only callers, including validation
// of omitted references and delta metadata. No temporary strings are needed.
struct SizeEncoder {
    size_t size = 0;
    void U(uint64_t, size_t n) { CHECK(n <= sizeof(uint64_t)); size += n; }
    void Raw(std::string_view value) { size += value.size(); }
    void Key(const PageKey& key) { Validate(key); size += kKeyBytes; }
    void Txn(const mvcc::TxnId& txn) { Validate(txn); size += kTxnBytes; }
};
class Decoder {
public:
    explicit Decoder(std::string_view bytes) : bytes_(bytes) {}
    uint64_t U(size_t n) {
        CHECK(n <= 8 && n <= bytes_.size() - pos_);
        uint64_t value = 0;
        for (size_t i = 0; i < n; ++i) value |= uint64_t(uint8_t(bytes_[pos_++])) << (8 * i);
        return value;
    }
    std::string_view Raw(size_t n) {
        CHECK(n <= bytes_.size() - pos_);
        auto r = bytes_.substr(pos_, n);
        pos_ += n;
        return r;
    }
    void End() { CHECK(pos_ == bytes_.size()) << "undo trailing/truncated fields"; }

private:
    std::string_view bytes_;
    size_t pos_ = 0;
};
template<class Sink>
void PutRef(Sink& e, const Ref& ref) {
    Validate(ref);
    if (ref.empty()) {
        e.Raw(ZeroBytes<kRefBytes>());
        return;
    }
    e.Key(ref.page);
    e.U(ref.slot, 4);
    e.U(ref.generation, 4);
    e.U(ref.lsn, 8);
}
Ref GetRef(Decoder& d) {
    const auto raw = d.Raw(kRefBytes);
    if (raw == ZeroBytes<kRefBytes>()) return {};
    Decoder fields(raw);
    Ref r;
    r.page = DecodeKey(fields.Raw(kKeyBytes));
    r.slot = fields.U(4);
    r.generation = fields.U(4);
    r.lsn = fields.U(8);
    fields.End();
    CHECK(!r.empty());
    Validate(r);
    return r;
}
// Replay validates the same image in Load, Apply, and Append. Reuse the
// parsed header only after every payload byte and the stored checksum match.
struct LastImage {
    std::array<char, PAGE_SIZE - kChecksumBytes> payload;
    uint64_t checksum;
    bool valid;
    std::optional<Header> verified_header;
    // Offset only: identical images may live in different scratch buffers.
    size_t tail_offset = 0;
};
// FNV-1a over a verified zero suffix is multiplication by a power of its prime.
uint64_t ChecksumWithZeroSuffix(const PageBytes& bytes, size_t used) {
    constexpr size_t payload_size = PAGE_SIZE - kChecksumBytes;
    CHECK(used <= payload_size);
    static constexpr auto suffix_factor = [] {
        std::array<uint64_t, (PAGE_SIZE - kChecksumBytes) / 64 + 1> powers{};
        uint64_t block = 1;
        for (size_t i = 0; i < 64; ++i) block *= kFnvPrime;
        powers[0] = 1;
        for (size_t i = 1; i < powers.size(); ++i) powers[i] = powers[i - 1] * block;
        return powers;
    }();
    const auto blocks = (payload_size - used) / 64;
    return Checksum({bytes.data(), payload_size - blocks * 64}) * suffix_factor[blocks];
}
LastImage& InspectPayload(const PageBytes& bytes) {
    static thread_local LastImage last{};
    if (last.valid && std::memcmp(last.payload.data(), bytes.data(), last.payload.size()) == 0)
        return last;
    last.verified_header.reset();
    // A zero byte in FNV-1a only multiplies by the prime modulo 2^64.
    // Verify the actual suffix, including bytes outside the declared used region.
    static constexpr std::array<char, 64> zeros{};
    size_t end = last.payload.size();
    while (end >= zeros.size() &&
           std::memcmp(bytes.data() + end - zeros.size(), zeros.data(), zeros.size()) == 0)
        end -= zeros.size();
    last.checksum = ChecksumWithZeroSuffix(bytes, end);
    std::memcpy(last.payload.data(), bytes.data(), last.payload.size());
    last.valid = true;
    return last;
}
void SetHeader(PageBytes& bytes, const Header& h, bool known_zero_tail = false) {
    PageEncoder e{bytes.data(), kPageHeaderBytes};
    e.U(kPageMagic, 4);
    e.U(h.shared ? kSharedPageFormat : kFormat, 4);
    e.Key(h.key);
    e.Txn(h.segment);
    e.U(h.init_lsn, 8);
    e.U(h.lsn, 8);
    if (!h.shared) {
        e.U(h.seal_lsn, 8);
        e.U(h.seal_previous, 8);
    }
    e.U(h.used, 4);
    e.U(h.count, 4);
    std::memset(bytes.data() + e.size, 0, kPageHeaderBytes - e.size);
    PageEncoder checksum{bytes.data() + PAGE_SIZE - kChecksumBytes, kChecksumBytes};
    checksum.U(known_zero_tail ? ChecksumWithZeroSuffix(bytes, h.used) : InspectPayload(bytes).checksum, 8);
}
struct Entry {
    uint64_t lsn, previous;
    std::string_view record;
    mvcc::TxnId owner;
};
Entry EntryAt(const PageBytes& bytes, const Header& h, uint32_t slot) {
    CHECK(slot < h.count);
    size_t pos = kPageHeaderBytes;
    Entry result{};
    uint64_t last_lsn = h.init_lsn;
    for (uint32_t i = 0; i < h.count; ++i) {
        CHECK(pos <= h.used && kEntryBytes <= h.used - pos);
        Decoder d({bytes.data() + pos, kEntryBytes});
        const auto length = d.U(4);
        CHECK(d.U(4) == kEntryComplete) << "incomplete undo record";
        CHECK(d.U(4) == 1) << "unsupported record generation";
        CHECK(d.U(4) == i);
        const auto lsn = d.U(8), previous = d.U(8);
        CHECK(length >= kMinRecordBytes && length <= h.used - pos - kEntryBytes);
        // A merged creation and first append share one LSN and have no predecessor.
        const bool first_append = i == 0 && previous == 0 && lsn == h.init_lsn;
        CHECK(lsn > previous && (first_append || previous == last_lsn) && lsn <= h.lsn);
        last_lsn = lsn;
        const size_t owner_bytes = h.shared && i ? kTxnBytes : 0;
        CHECK(length >= kMinRecordBytes + owner_bytes);
        if (i == slot) {
            const char* data = bytes.data() + pos + kEntryBytes;
            const auto owner = owner_bytes ? DecodeTxn({data, owner_bytes}) : h.segment;
            result = {lsn, previous, {data + owner_bytes, length - owner_bytes}, owner};
        }
        pos += kEntryBytes + length;
    }
    CHECK(h.seal_lsn ? h.seal_previous == last_lsn : h.lsn == last_lsn);
    CHECK(pos == h.used) << "undo used boundary differs from entries";
    return result;
}
}  // namespace
uint64_t Checksum(std::string_view bytes) {
    uint64_t h = 14695981039346656037ULL;
    for (uint8_t b : bytes) {
        h ^= b;
        h *= kFnvPrime;
    }
    return h;
}
void Validate(const mvcc::TxnId& id) {
    CHECK(id.local > 0 && id.home < MAX_REMOTE_NODE_NUM);
}
void Validate(const PageKey& k) {
    CHECK(k.kind == PageKind::Undo && k.epoch.size() == 16 && k.epoch != ZeroBytes<16>())
        << "not an undo page";
    CHECK(k.writer < MAX_REMOTE_NODE_NUM && k.number > 0 &&
          k.number < uint32_t(std::numeric_limits<int32_t>::max()));
    CHECK(k.generation == 1) << "P2 never reuses pages; generation must be one";
}
void Validate(const Ref& r) {
    if (r.empty()) {
        CHECK(r == Ref{}) << "partially null undo reference";
        return;
    }
    Validate(r.page);
    CHECK(r.generation == 1 && r.slot < (PAGE_SIZE - kPageHeaderBytes) / (kEntryBytes + kMinRecordBytes));
}
bool ValidRefBytes(std::string_view bytes) {
    if (bytes.size() != kRefBytes) return false;
    if (bytes == ZeroBytes<kRefBytes>()) return true;
    const auto raw = bytes.substr(0, kKeyBytes);
    // kind=Undo, 16 non-NUL epoch bytes, writer<100, number>1, generation=1.
    uint32_t kind, writer, number, reserved;
    uint64_t generation;
    memcpy(&kind, raw.data(), 4);
    const auto epoch = raw.substr(4, 16);
    memcpy(&writer, raw.data() + 20, 4);
    memcpy(&number, raw.data() + 24, 4);
    memcpy(&generation, raw.data() + 28, 8);
    memcpy(&reserved, raw.data() + 36, 4);
    uint32_t slot, ref_generation;
    uint64_t lsn;
    memcpy(&slot, bytes.data() + kKeyBytes, 4);
    memcpy(&ref_generation, bytes.data() + kKeyBytes + 4, 4);
    memcpy(&lsn, bytes.data() + kKeyBytes + 8, 8);
    return kind == uint32_t(PageKind::Undo) && epoch != ZeroBytes<16>() &&
           writer < MAX_REMOTE_NODE_NUM && number > 0 &&
           number < uint32_t(std::numeric_limits<int32_t>::max()) && generation == 1 &&
           reserved == 0 && ref_generation == 1 && lsn > 0 &&
           slot < (PAGE_SIZE - kPageHeaderBytes) / (kEntryBytes + kMinRecordBytes);
}
std::string EncodeRef(const Ref& ref) { Encoder e; PutRef(e,ref); return e.bytes; }
Ref DecodeRef(std::string_view bytes) { CHECK(bytes.size()==kRefBytes); Decoder d(bytes); auto ref=GetRef(d); d.End(); return ref; }
std::string EncodeKey(const PageKey& k) {
    Encoder e;
    e.bytes.reserve(kKeyBytes);
    PutKey(e, k);
    CHECK(e.bytes.size() == kKeyBytes);
    return e.bytes;
}
PageKey DecodeKey(std::string_view bytes) {
    CHECK(bytes.size() == kKeyBytes);
    Decoder d(bytes);
    PageKey k;
    k.kind = PageKind(d.U(4));
    k.epoch = std::string(d.Raw(16));
    k.writer = d.U(4);
    k.number = d.U(4);
    k.generation = d.U(8);
    CHECK(d.U(4) == 0);
    d.End();
    Validate(k);
    return k;
}
std::string EncodeTxn(const mvcc::TxnId& id) {
    Encoder e;
    e.bytes.reserve(kTxnBytes);
    PutTxn(e, id);
    return e.bytes;
}
mvcc::TxnId DecodeTxn(std::string_view bytes) {
    CHECK(bytes.size() == kTxnBytes);
    Decoder d(bytes);
    mvcc::TxnId id;
    id.home = d.U(4);
    id.local = d.U(8);
    d.End();
    Validate(id);
    return id;
}
template<class Sink>
static void PutRow(Sink& e, const RowImage& r, bool include_ref) {
    CHECK(r.id.table < 10000 && r.id.page > 0 && r.id.page < uint32_t(std::numeric_limits<int32_t>::max()) &&
          r.id.slot < PAGE_SIZE && r.value.size() <= kMaxValueBytes);
    e.U(kFormat, 4);
    e.U(r.id.table, 4);
    e.U(r.id.page, 4);
    e.U(r.id.slot, 4);
    e.U(r.id.key, 8);
    e.U(r.version.initial, 1);
    e.U(r.version.deleted, 1);
    if (r.version.initial) {
        CHECK(r.version.creator == mvcc::TxnId{});
        e.Raw(ZeroBytes<kTxnBytes>());
    } else
        e.Txn(r.version.creator);
    if (include_ref) PutRef(e, r.previous);
    else Validate(r.previous);
    e.U(r.value.size(), 4);
    e.Raw(r.value);
}
void ValidateRow(const RowImage& row) {
    SizeEncoder sink;
    PutRow(sink, row, false);  // Validate the history reference without emitting it.
}
std::string EncodeRow(const RowImage& r) {
    Encoder e;
    e.bytes.reserve(kRowFixedBytes + r.value.size());
    PutRow(e, r, true);
    return e.bytes;
}
static RowImage ReadRow(std::string_view bytes, bool include_ref) {
    Decoder d(bytes);
    RowImage r;
    CHECK(d.U(4) == kFormat);
    r.id.table = d.U(4);
    r.id.page = d.U(4);
    r.id.slot = d.U(4);
    r.id.key = d.U(8);
    auto initial = d.U(1), deleted = d.U(1);
    CHECK(initial <= 1 && deleted <= 1);
    r.version.initial = initial;
    r.version.deleted = deleted;
    auto creator = d.Raw(kTxnBytes);
    if (initial)
        CHECK(creator == ZeroBytes<kTxnBytes>());
    else
        r.version.creator = DecodeTxn(creator);
    if (include_ref) r.previous = GetRef(d);
    auto size = d.U(4);
    CHECK(size <= kMaxValueBytes);
    r.value = std::string(d.Raw(size));
    d.End();
    CHECK(r.id.table < 10000 && r.id.page > 0 && r.id.page < uint32_t(INT32_MAX) && r.id.slot < PAGE_SIZE);
    return r;
}
RowImage DecodeRow(std::string_view bytes) { return ReadRow(bytes, true); }
std::pair<size_t, size_t> ChangedSpan(std::string_view before, std::string_view after) {
    CHECK(before.size() == after.size());
    size_t first = 0, end = before.size();
    while (first < end && before[first] == after[first]) ++first;
    while (end > first && before[end - 1] == after[end - 1]) --end;
    return {first, end - first};
}
std::optional<ValueChange> Record::CompactFor(std::string_view successor) {
    CHECK(!delta);
    const auto length = old.value.size();
    if (length != successor.size() || length <= kDeltaHeaderBytes) return std::nullopt;
    CHECK(length <= kMaxValueBytes);
    ValueChange change{ChangedSpan(old.value, successor), uint32_t(length), std::nullopt};
    const auto [first, count] = change.span;
    if (count + kDeltaHeaderBytes < length) {
        delta = ValueDelta{change.length, uint32_t(first), butil::crc32c::Value(successor.data(), length)};
        change.successor_crc = delta->successor_crc;
        old.value = old.value.substr(first, count);
    }
    return change;
}
void Record::CheckSuccessor(std::string_view successor) const {
    if (delta) {
        CHECK(successor.size() == delta->length &&
              butil::crc32c::Value(successor.data(), successor.size()) == delta->successor_crc)
            << "undo delta successor value mismatch";
    }
}
RowImage Record::RestorePrevious(const RowImage& successor, const Ref& ref) const {
    CHECK(!ref.empty() && successor.previous == ref && old.id == successor.id);
    if (!delta) return old;
    CheckSuccessor(successor.value);
    RowImage restored = old;
    restored.value = successor.value;
    restored.value.replace(delta->offset, old.value.size(), old.value);
    return restored;
}
template<class Sink>
static void PutRecord(Sink& e, const Record& r) {
    CHECK(r.sequence > 0 && ((r.sequence == 1) == r.previous_txn.empty()));
    e.U(r.sequence, 8);
    const bool txn_ref = !r.previous_txn.empty(), row_ref = !r.old.previous.empty();
    const bool compact = !r.fixed_refs_on_disk && (!txn_ref || !row_ref);
    if (compact) e.U(kCompactRefs | (txn_ref ? kTxnRefPresent : 0) | (row_ref ? kRowRefPresent : 0), 1);
    if (!compact || txn_ref) PutRef(e, r.previous_txn);
    else Validate(r.previous_txn);
    if (r.delta) {
        ValidateDelta(r);
        e.U(kDeltaFormat, 4);
        e.U(r.delta->length, 4);
        e.U(r.delta->offset, 4);
        e.U(r.delta->successor_crc, 4);
    }
    PutRow(e, r.old, !compact || row_ref);
}
size_t EncodedRecordSize(const Record& r) {
    SizeEncoder e;
    PutRecord(e, r);
    return e.size;
}
std::string EncodeRecord(const Record& r) {
    Encoder e;
    CHECK(r.old.value.size() <= kMaxValueBytes);
    e.bytes.reserve(kRecordFixedBytes + r.old.value.size() + (r.delta ? kDeltaHeaderBytes : 0));
    PutRecord(e, r);
    return std::move(e.bytes);
}
Record DecodeRecord(std::string_view bytes) {
    CHECK(bytes.size() >= kMinRecordBytes);
    Decoder d(bytes);
    Record r;
    r.sequence = d.U(8);
    const auto tag = uint8_t(bytes[8]);
    const bool compact = (tag & kCompactRefs) != 0;
    size_t prefix = 8;
    if (compact) {
        CHECK(d.U(1) == tag && tag <= kCompactRefs + kRowRefPresent);
        ++prefix;
    }
    r.fixed_refs_on_disk = !compact;
    if (!compact || (tag & kTxnRefPresent)) {
        r.previous_txn = GetRef(d);
        CHECK(!compact || !r.previous_txn.empty());
        prefix += kRefBytes;
    }
    auto payload = d.Raw(bytes.size() - prefix);
    Decoder header(payload);
    if (header.U(4) == kDeltaFormat) {
        r.delta = ValueDelta{uint32_t(header.U(4)), uint32_t(header.U(4)), uint32_t(header.U(4))};
        payload.remove_prefix(kDeltaHeaderBytes);
    }
    r.old = ReadRow(payload, !compact || (tag & kRowRefPresent));
    CHECK(!compact || !(tag & kRowRefPresent) || !r.old.previous.empty());
    if (r.delta) ValidateDelta(r);
    d.End();
    CHECK(r.sequence > 0 && ((r.sequence == 1) == r.previous_txn.empty()));
    return r;
}
page_id_t PageNumber(const PageKey& key) {
    Validate(key);
    CHECK(key.generation == 1) << "undo page reuse is not implemented";
    const uint64_t number = (uint64_t(key.number) - 1) * MAX_REMOTE_NODE_NUM + key.writer + 1;
    CHECK(number <= uint64_t(std::numeric_limits<page_id_t>::max()));
    return static_cast<page_id_t>(number);
}
PageKey PageIdentity(const std::string& epoch, page_id_t number) {
    CHECK(number > 0);
    PageKey key{PageKind::Undo, epoch, uint32_t(number - 1) % MAX_REMOTE_NODE_NUM,
                uint32_t(number - 1) / MAX_REMOTE_NODE_NUM + 1, 1};
    Validate(key);
    return key;
}
std::string SpaceFile(const PageKey& k) {
    Validate(k);
    const char* digits = "0123456789abcdef";
    std::string hex;
    hex.reserve(k.epoch.size() * 2);
    for (uint8_t byte : k.epoch) {
        hex += digits[byte >> 4];
        hex += digits[byte & 15];
    }
    return "UNDO_" + hex + "_" + std::to_string(k.writer) + ".pages";
}
static Header InspectWithTail(const PageBytes& bytes, size_t* tail_offset) {
    Decoder checksum({bytes.data() + PAGE_SIZE - kChecksumBytes, kChecksumBytes});
    auto& image = InspectPayload(bytes);
    CHECK(checksum.U(8) == image.checksum) << "undo page checksum mismatch";
    if (image.verified_header) {
        if (tail_offset) *tail_offset = image.tail_offset;
        return *image.verified_header;
    }
    Decoder d({bytes.data(), kPageHeaderBytes});
    Header h;
    CHECK(d.U(4) == kPageMagic);
    const auto format = d.U(4);
    CHECK(format == kFormat || format == kSharedPageFormat);
    h.shared = format == kSharedPageFormat;
    h.key = DecodeKey(d.Raw(kKeyBytes));
    h.segment = DecodeTxn(d.Raw(kTxnBytes));
    h.init_lsn = d.U(8);
    h.lsn = d.U(8);
    if (!h.shared) {
        h.seal_lsn = d.U(8);
        h.seal_previous = d.U(8);
    }
    h.used = d.U(4);
    h.count = d.U(4);
    CHECK(h.init_lsn > 0 && h.lsn >= h.init_lsn && h.used >= kPageHeaderBytes &&
          h.used <= PAGE_SIZE - kChecksumBytes);
    CHECK(h.count <= (PAGE_SIZE - kPageHeaderBytes) / (kEntryBytes + kMinRecordBytes));
    CHECK(h.seal_lsn ? (h.seal_lsn == h.lsn && h.seal_previous >= h.init_lsn && h.seal_previous < h.seal_lsn)
                     : h.seal_previous == 0);
    image.tail_offset = 0;
    if (h.count) {
        // EntryAt checks every entry and the final used boundary regardless of slot.
        const auto tail = EntryAt(bytes, h, h.count - 1);
        image.tail_offset = tail.record.data() - bytes.data();
    } else {
        CHECK(h.used == kPageHeaderBytes);
    }
    if (tail_offset) *tail_offset = image.tail_offset;
    image.verified_header = h;
    return h;
}
Header Inspect(const PageBytes& bytes) { return InspectWithTail(bytes, nullptr); }
PageBytes Initialize(const PageKey& k, const mvcc::TxnId& segment, uint64_t lsn, bool shared) {
    Validate(k);
    Validate(segment);
    CHECK(lsn > 0);
    PageBytes bytes{};
    Header h{k, segment, lsn, lsn, 0, 0, uint32_t(kPageHeaderBytes), 0, shared};
    SetHeader(bytes, h);
    return bytes;
}
static bool FitsHeader(const Header& h, const Record& record) {
    const auto size = EncodedRecordSize(record);
    const size_t owner_bytes = h.shared && h.count ? kTxnBytes : 0;
    return !h.seal_lsn && size + kEntryBytes + owner_bytes <= PAGE_SIZE - kChecksumBytes - h.used;
}
bool Fits(const PageBytes& bytes, const Record& record) {
    return FitsHeader(Inspect(bytes), record);
}

static void WriteEntry(PageBytes& bytes, Header& h, uint32_t slot, const Record& record,
                       uint64_t previous, uint64_t lsn, const mvcc::TxnId* owner, bool known_zero_tail) {
    const bool first_append = !h.count && previous == 0 && h.init_lsn == lsn && h.lsn == lsn;
    CHECK(!h.seal_lsn && slot == h.count && (first_append || h.lsn == previous) && lsn > previous);
    CHECK(kEntryBytes <= PAGE_SIZE - kChecksumBytes - h.used);
    CHECK(record.old.previous.empty() || record.old.previous.page.epoch == h.key.epoch);
    CHECK(h.shared == (owner != nullptr));
    if (h.shared && !slot) CHECK(*owner == h.segment);
    if (!record.previous_txn.empty())
        CHECK(record.previous_txn.page.epoch == h.key.epoch &&
              record.previous_txn.page.writer == h.key.writer && record.previous_txn.lsn < lsn);
    PageEncoder payload{bytes.data() + h.used + kEntryBytes,
                        PAGE_SIZE - kChecksumBytes - h.used - kEntryBytes};
    if (h.shared && slot) payload.Txn(*owner);
    PutRecord(payload, record);
    PageEncoder entry{bytes.data() + h.used, kEntryBytes};
    entry.U(payload.size, 4);
    entry.U(kEntryComplete, 4);
    entry.U(1, 4);
    entry.U(slot, 4);
    entry.U(lsn, 8);
    entry.U(previous, 8);
    CHECK(entry.size == kEntryBytes);
    h.used += entry.size + payload.size;
    ++h.count;
    h.lsn = lsn;
    SetHeader(bytes, h, known_zero_tail);
}

AppendPage::AppendPage(PageKey key) {
    Validate(key);
    header_.key = std::move(key);
    header_.shared = true;
}
bool AppendPage::Fits(const Record& record) const { return FitsHeader(header_, record); }

void AppendPage::Apply(const mvcc::TxnId& txn, const Record& record, uint32_t slot,
                       uint64_t previous, uint64_t lsn) {
    CHECK(slot == slots_.size());
    if (!slot) {
        CHECK(!previous && lsn);
        header_.segment = txn;
        header_.init_lsn = header_.lsn = lsn;
    }
    const auto& ref = record.previous_txn;
    if (!ref.empty() && ref.page == header_.key) {
        CHECK(ref.slot < slots_.size());
        const auto& prior = slots_[ref.slot];
        CHECK(prior.owner == txn && prior.lsn == ref.lsn && prior.sequence + 1 == record.sequence);
    }
    WriteEntry(image_, header_, slot, record, previous, lsn, &txn, true);
    slots_.push_back({txn, lsn, record.sequence});
}

void Append(PageBytes& bytes, uint32_t slot, const Record& record, uint64_t previous, uint64_t lsn,
            const mvcc::TxnId* owner) {
    size_t tail_offset;
    auto h = InspectWithTail(bytes, &tail_offset);
    CHECK(h.shared == (owner != nullptr));
    if (h.shared && !record.previous_txn.empty() && record.previous_txn.page == h.key) {
        const auto prior = ReadRecord(bytes, record.previous_txn, owner);
        CHECK(prior.sequence + 1 == record.sequence);
    }
    if (!h.shared && h.count) {
        // On an unsealed page the validated final entry ends at h.used and has h.lsn.
        const std::string_view tail(bytes.data() + tail_offset, h.used - tail_offset);
        const Ref expected{h.key, h.count - 1, 1, h.lsn};
        CHECK(record.previous_txn == expected &&
              record.sequence == DecodeRecord(tail).sequence + 1);
    }
    WriteEntry(bytes, h, slot, record, previous, lsn, owner, false);
}
void Seal(PageBytes& bytes, uint64_t previous, uint64_t lsn) {
    auto h = Inspect(bytes);
    CHECK(!h.shared && !h.seal_lsn && h.lsn == previous && lsn > previous);
    h.seal_previous = previous;
    h.seal_lsn = lsn;
    h.lsn = lsn;
    SetHeader(bytes, h);
}
Record ReadRecord(const PageBytes& bytes, const Ref& ref, const mvcc::TxnId* owner) {
    Validate(ref);
    CHECK(!ref.empty());
    auto h = Inspect(bytes);
    CHECK(h.key == ref.page && h.lsn >= ref.lsn);
    auto entry = EntryAt(bytes, h, ref.slot);
    CHECK(entry.lsn == ref.lsn && (!owner || entry.owner == *owner));
    return DecodeRecord(entry.record);
}
Record Read(const PageBytes& bytes, const Ref& ref, const RowId& expected, const mvcc::TxnId* owner) {
    auto record = ReadRecord(bytes, ref, owner);
    CHECK(record.old.id == expected) << "undo RID/key mismatch";
    return record;
}
void CheckInitializeReplay(const PageBytes& bytes, uint64_t lsn) {
    const auto h = Inspect(bytes);
    CHECK(h.init_lsn == lsn && (!h.count || EntryAt(bytes, h, 0).previous == lsn));
}
void CheckAppendReplay(const PageBytes& bytes, uint32_t slot, const Record& r, uint64_t previous,
                       uint64_t lsn, const mvcc::TxnId* owner) {
    auto h = Inspect(bytes);
    auto entry = EntryAt(bytes, h, slot);
    const auto encoded = EncodeRecord(r);
    CHECK((!owner || entry.owner == *owner) && entry.lsn == lsn && entry.previous == previous && entry.record == encoded)
        << "contradictory duplicate undo redo";
}
}  // namespace undo
