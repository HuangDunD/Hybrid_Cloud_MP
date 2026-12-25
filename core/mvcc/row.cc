#include "mvcc/row.h"
#include "util/bitmap.h"
namespace mvcc {
static_assert(sizeof(RowFields{}.history) == undo::kRefBytes);
DataItem* RowAt(char* data, const RmFileHdr& file, const undo::RowId& id) {
    file.CheckFormat();
    CHECK(id.page > 0 && id.slot < uint32_t(file.num_records_per_page_));
    const size_t offset =
        sizeof(RmPageHdr) + file.bitmap_size_ + id.slot * (file.record_size_ + sizeof(itemkey_t));
    CHECK(offset + sizeof(itemkey_t) + file.record_size_ <= PAGE_SIZE);
    CHECK(Bitmap::is_set(data + sizeof(RmPageHdr), id.slot)) << "MVCC must retain the physical slot";
    itemkey_t key;
    memcpy(&key, data + offset, sizeof(key));
    CHECK(key == id.key);
    auto* item = reinterpret_cast<DataItem*>(data + offset + sizeof(key));
    CHECK(item->table_id == int(id.table) && item->value_size > 0 &&
          size_t(file.record_size_) == sizeof(DataItem) + item->value_size);
    CHECK(item->mvcc.format == RowFields{}.format && item->mvcc.has_creator_stamp <= 1 && item->mvcc.initial <= 1 &&
          item->valid <= 1);
    return item;
}
namespace {
undo::RowImage RowFromValue(const DataItem& item, const char* value, const undo::RowId& id) {
    undo::RowImage row;
    row.id = id;
    row.version.initial = item.mvcc.initial;
    row.version.deleted = !item.valid;
    if (row.version.initial) {
        CHECK(item.mvcc.creator_local == 0 && item.mvcc.creator_home == 0);
    } else
        row.version.creator = {item.mvcc.creator_home, item.mvcc.creator_local};
    if (item.mvcc.has_creator_stamp) {
        CHECK(!row.version.initial && item.commitTimeStamp);
        row.version.commit_hint = item.commitTimeStamp;
    }
    row.previous = undo::DecodeRef({item.mvcc.history.data(), item.mvcc.history.size()});
    CHECK(row.version.initial == row.previous.empty()) << "P3 existing-row lineage";
    CHECK(item.value_size > 0);
    row.value.assign(value, item.value_size);
    return row;
}
}  // namespace
undo::RowImage RowImageFromDisk(const DataItem& item, const undo::RowId& id) {
    return RowFromValue(item, reinterpret_cast<const char*>(&item) + sizeof(item), id);
}
undo::RowImage RowImageFromItem(const DataItem& item, const undo::RowId& id) {
    // Heap/serialized items carry their value behind the item->value pointer;
    // it is not necessarily contiguous with the DataItem struct.
    CHECK(item.value != nullptr);
    return RowFromValue(item, reinterpret_cast<const char*>(item.value), id);
}
undo::RowImage CopyRow(const char* data, const RmFileHdr& file, const undo::RowId& id) {
    return CopyRow(*RowAt(const_cast<char*>(data), file, id), id);
}
undo::RowImage CopyRow(const DataItem& disk, const undo::RowId& id) {
    auto row = RowImageFromDisk(disk, id);
    undo::ValidateRow(row);
    return row;
}
void SetFields(DataItem& item, const undo::RowImage& row) {
    item.valid = !row.version.deleted;
    item.mvcc = RowFields{};
    item.mvcc.initial = row.version.initial;
    if (!row.version.initial) {
        undo::Validate(row.version.creator);
        item.mvcc.creator_home = row.version.creator.home;
        item.mvcc.creator_local = row.version.creator.local;
    }
    const auto ref = undo::EncodeRef(row.previous);
    memcpy(item.mvcc.history.data(), ref.data(), ref.size());
}
void InstallRow(DataItem& disk, const undo::RowImage& row) {
    CHECK(disk.table_id == int(row.id.table) && disk.value_size == int(row.value.size()));
    SetFields(disk, row);
    memcpy(reinterpret_cast<char*>(&disk) + sizeof(DataItem), row.value.data(), row.value.size());
}
void SetPrivateRowHeader(DataItem& item, const undo::RowImage& row) {
    CHECK(item.value && size_t(item.value_size) == row.value.size());
    item.table_id = row.id.table;
    item.lock = UNLOCKED;
    item.version = 0;
    item.prev_lsn = 0;
    item.user_insert = 0;
    item.txn_home_node = 0;
    item.lock_wait_record_node = 0;
    item.timeStamp = 0;
    SetFields(item, row);
    item.commitTimeStamp = row.version.commit_hint;
    item.mvcc.has_creator_stamp = item.commitTimeStamp != 0;
}
void CopyToItem(DataItem& item, const undo::RowImage& row) {
    if (!item.value || size_t(item.value_size) != row.value.size()) {
        auto* value = new uint8_t[row.value.size()];
        delete[] item.value;
        item.value = value;
        item.value_size = static_cast<int>(row.value.size());
    }
    memcpy(item.value, row.value.data(), row.value.size());
    SetPrivateRowHeader(item, row);
}
}  // namespace mvcc
