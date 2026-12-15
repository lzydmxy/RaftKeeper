#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <optional>
#include <set>
#include <unistd.h>
#include <vector>

#include <Service/SnapshotConverter.h>
#ifdef __linux__
#    include <fcntl.h>
#    include <sys/syscall.h>

#    include <linux/fs.h>
#elif defined(__APPLE__)
#    include <stdio.h>
#endif

#include <Common/Exception.h>
#include <Common/IO/ReadBufferFromFile.h>
#include <Common/IO/ReadBufferFromMemory.h>
#include <Common/IO/ReadHelpers.h>
#include <common/scope_guard.h>

#include <Service/Crc32.h>
#include <Service/NuRaftLogSnapshot.h>
#include <Service/ZstdLogCodec.h>
#include <ZooKeeper/ZooKeeperIO.h>

namespace RK
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int CORRUPTED_SNAPSHOT;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
}

namespace
{

    struct SourceSnapshot
    {
        SnapObject identity;
        std::map<UInt64, String> objects;
    };

    bool isWithin(const std::filesystem::path & path, const std::filesystem::path & parent)
    {
        return std::mismatch(parent.begin(), parent.end(), path.begin(), path.end()).first == parent.end();
    }

    SourceSnapshot parseSnapshot(const String & prefix, const std::vector<std::filesystem::path> & entries)
    {
        SourceSnapshot snapshot;
        for (const auto & path : entries)
        {
            const auto name = path.filename().string();
            auto status = std::filesystem::symlink_status(path);
            if (std::filesystem::is_symlink(status) || !std::filesystem::is_regular_file(status))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot object must be a regular file: {}", path.string());

            Strings tokens;
            splitInto<'_'>(tokens, name);
            if ((tokens.size() != 4 && tokens.size() != 5) || tokens[1].empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid snapshot filename {}", name);
            /// tokens[1] is create_time and may be any nonempty string.
            for (size_t i = 2; i < tokens.size(); ++i)
            {
                UInt64 value;
                auto [end, error] = std::from_chars(tokens[i].data(), tokens[i].data() + tokens[i].size(), value);
                if (error != std::errc() || end != tokens[i].data() + tokens[i].size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid snapshot filename {}", name);
            }
            SnapObject identity;
            if (!identity.parseInfoFromObjectName(name) || identity.object_id == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid snapshot filename {}", name);
            snapshot.identity = identity;
            if (!snapshot.objects.emplace(identity.object_id, path.string()).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate snapshot object {} for {}", identity.object_id, prefix);
        }
        return snapshot;
    }

    std::map<String, SourceSnapshot> findSnapshots(const std::filesystem::path & input, const std::optional<String> & only_prefix)
    {
        /// Group raw names first: an explicit prefix selection must not be blocked by
        /// malformed, symlinked or duplicate objects in unrelated snapshots.
        std::map<String, std::vector<std::filesystem::path>> grouped;
        for (const auto & entry : std::filesystem::directory_iterator(input))
        {
            auto name = entry.path().filename().string();
            if (!name.starts_with("snapshot_"))
                continue;
            auto prefix = name.substr(0, name.rfind('_'));
            if (only_prefix && prefix != *only_prefix)
                continue;
            grouped[prefix].push_back(entry.path());
        }

        std::map<String, SourceSnapshot> snapshots;
        for (const auto & [prefix, entries] : grouped)
            snapshots.emplace(prefix, parseSnapshot(prefix, entries));
        return snapshots;
    }

    /// Batch elements of one snapshot, grouped by batch type. Node, session, ACL and counter elements
    /// are encoded identically in V2-V4, so the source and the target must hold the same elements.
    using RawElements = std::map<SnapshotBatchType, std::multiset<String>>;

    /// Walks every object of one snapshot without the store's node/session/ACL parsers, so a bug in
    /// those parsers cannot make a wrong source and a wrong target compare equal. Batch framing, batch
    /// CRCs, the tail checksum and OBJECTCOUNT are re-checked here as well. OBJECTCOUNT is the only
    /// element that must differ between source and target, so it is validated and not reported.
    template <typename OnElement>
    void walkSnapshot(const std::map<UInt64, String> & objects, OnElement && on_element)
    {
        for (const auto & [id, path] : objects)
        {
            ReadBufferFromFile in(path);
            auto file_size = std::filesystem::file_size(path);
            UInt64 magic;
            readIntBinary(magic, in);
            if (!isSnapshotFileHeader(magic))
                throw Exception(ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} has no file header", path);
            auto format = readSnapshotFormat(in);

            UInt32 checksum = 0;
            while (true)
            {
                if (in.eof())
                    throw Exception(ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} has no tail", path);

                auto batch_offset = in.getPosition();
                readIntBinary(magic, in);
                if (isSnapshotFileTail(magic))
                {
                    UInt32 file_checksum;
                    readIntBinary(file_checksum, in);
                    if (file_checksum != checksum)
                        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "Snapshot object {} checksum doesn't match", path);
                    break;
                }
                in.seek(batch_offset, SEEK_SET);

                UInt32 data_length;
                UInt32 data_crc;
                readIntBinary(data_length, in);
                readIntBinary(data_crc, in);
                /// Every batch is followed by at least the 8-byte tail and the 4-byte checksum.
                if (static_cast<UInt64>(in.getPosition()) + data_length + 12 > file_size)
                    throw Exception(
                        ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} batch length {} exceeds file size {}", path, data_length, file_size);

                String body(data_length, '\0');
                in.readStrict(body.data(), data_length);
                if (!verifyCRC32(body.data(), data_length, data_crc))
                    throw Exception(ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} batch crc doesn't match", path);
                checksum = updateCheckSum(checksum, data_crc);

                if (format.codec == SnapshotCodec::Zstd)
                {
                    auto raw = ZstdLogCodec::decompress(body.data(), body.size());
                    body.assign(reinterpret_cast<const char *>(raw->data_begin()), raw->size());
                }

                ReadBufferFromMemory body_in(body.data(), body.size());
                int32_t type;
                int32_t count;
                readIntBinary(type, body_in);
                readIntBinary(count, body_in);
                if (type < 0 || type > static_cast<int32_t>(SnapshotBatchType::SNAPSHOT_TYPE_ACLMAP) || count < 0
                    || static_cast<size_t>(count) > body_in.available() / sizeof(int32_t))
                    throw Exception(ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} has an invalid batch header", path);

                for (int32_t i = 0; i < count; ++i)
                {
                    int32_t element_size;
                    readIntBinary(element_size, body_in);
                    if (element_size < 0 || static_cast<size_t>(element_size) > body_in.available())
                        throw Exception(ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} has an invalid batch element size", path);
                    String element(element_size, '\0');
                    body_in.readStrict(element.data(), element_size);

                    if (static_cast<SnapshotBatchType>(type) == SnapshotBatchType::SNAPSHOT_TYPE_UINTMAP)
                    {
                        ReadBufferFromMemory element_in(element.data(), element.size());
                        String key;
                        int64_t value;
                        Coordination::read(key, element_in);
                        Coordination::read(value, element_in);
                        if (key == "OBJECTCOUNT")
                        {
                            if (value != static_cast<int64_t>(objects.size()))
                                throw Exception(
                                    ErrorCodes::CORRUPTED_SNAPSHOT,
                                    "Snapshot object {} reports {} objects, found {}",
                                    path,
                                    value,
                                    objects.size());
                            continue;
                        }
                    }
                    on_element(static_cast<SnapshotBatchType>(type), std::move(element));
                }
                if (body_in.available() != 0)
                    throw Exception(
                        ErrorCodes::CORRUPTED_SNAPSHOT, "Snapshot object {} has {} bytes after the last batch element", path, body_in.available());
            }
        }
    }

    /// Matches every target element with a source element of the same batch type. This is exact and
    /// independent of the store's parsers; it does not depend on element order or object layout.
    void verifyElements(const std::map<UInt64, String> & source, const std::map<UInt64, String> & target)
    {
        RawElements expected;
        walkSnapshot(source, [&](SnapshotBatchType type, String && element) { expected[type].insert(std::move(element)); });

        walkSnapshot(
            target,
            [&](SnapshotBatchType type, String && element)
            {
                auto type_it = expected.find(type);
                if (type_it == expected.end())
                    throw Exception(
                        ErrorCodes::CORRUPTED_SNAPSHOT, "Converted snapshot has unexpected batch type {}", static_cast<int32_t>(type));
                auto element_it = type_it->second.find(element);
                if (element_it == type_it->second.end())
                    throw Exception(
                        ErrorCodes::CORRUPTED_SNAPSHOT,
                        "Converted snapshot has an element missing from the source (batch type {})",
                        static_cast<int32_t>(type));
                type_it->second.erase(element_it);
            });

        for (const auto & [type, elements] : expected)
            if (!elements.empty())
                throw Exception(
                    ErrorCodes::CORRUPTED_SNAPSHOT,
                    "Converted snapshot is missing {} element(s) of batch type {}",
                    elements.size(),
                    static_cast<int32_t>(type));
    }

    void publishDirectory(const String & source, const String & destination)
    {
#ifdef __linux__
        if (::syscall(SYS_renameat2, AT_FDCWD, source.c_str(), AT_FDCWD, destination.c_str(), RENAME_NOREPLACE) == 0)
            return;
        if (errno != EINVAL && errno != ENOTSUP && errno != ENOSYS)
            throwFromErrno(
                "Cannot publish converted snapshot without overwriting " + destination, ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR);
#elif defined(__APPLE__)
        if (::renamex_np(source.c_str(), destination.c_str(), RENAME_EXCL) == 0)
            return;
        if (errno != EINVAL && errno != ENOTSUP && errno != ENOSYS)
            throwFromErrno(
                "Cannot publish converted snapshot without overwriting " + destination, ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR);
#endif
        /// Fallback for platforms or filesystems without no-replace rename (FreeBSD, NFS, FUSE).
        /// The existence check and rename are not atomic against concurrent writers.
        std::error_code ec;
        auto status = std::filesystem::symlink_status(destination, ec);
        if (ec)
            throw Exception(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
                "Cannot inspect converted snapshot destination {}: {}",
                destination,
                ec.message());
        if (std::filesystem::exists(status))
            throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, "Destination already exists: {}", destination);
        std::filesystem::rename(source, destination, ec);
        if (ec)
            throw Exception(
                ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
                "Cannot publish converted snapshot to {}: {}",
                destination,
                ec.message());
    }

}

SnapshotConversionResult downgradeSnapshot(
    const String & input_dir,
    const String & output_dir,
    SnapshotVersion target_version,
    const std::optional<String> & snapshot_prefix)
{
    namespace fs = std::filesystem;
    if (target_version != SnapshotVersion::V2 && target_version != SnapshotVersion::V3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Target snapshot version must be 2 or 3");
    if (input_dir.empty() || output_dir.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Input and output directories are required");

    auto input = fs::canonical(input_dir);
    auto requested_output = fs::absolute(output_dir);
    /// Strip trailing slashes so "dir/" and "dir" behave identically.
    while (requested_output != requested_output.root_path() && requested_output.filename().empty())
        requested_output = requested_output.parent_path();
    auto output = fs::weakly_canonical(requested_output);
    if (!fs::is_directory(input) || !fs::is_directory(output.parent_path()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Input and output parent must be existing directories");
    if (isWithin(input, output) || isWithin(output, input))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Input and output directories must not overlap");
    /// exists(symlink_status) is true for symlinks (even dangling ones), so it covers both cases.
    if (fs::exists(fs::symlink_status(requested_output)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Output directory must not exist: {}", output_dir);

    if (snapshot_prefix && snapshot_prefix->empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot prefix must not be empty");
    auto snapshots = findSnapshots(input, snapshot_prefix);
    if (snapshots.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No snapshots found in {}", input.string());
    auto selected = snapshots.end();
    if (snapshot_prefix)
    {
        selected = snapshots.find(*snapshot_prefix);
        if (selected == snapshots.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Snapshot prefix not found: {}", *snapshot_prefix);
    }
    else
    {
        auto key = [](const auto & item) { return std::pair(item.second.identity.log_last_term, item.second.identity.log_last_index); };
        selected
            = std::max_element(snapshots.begin(), snapshots.end(), [&](const auto & lhs, const auto & rhs) { return key(lhs) < key(rhs); });
        if (std::count_if(snapshots.begin(), snapshots.end(), [&](const auto & item) { return key(item) == key(*selected); }) != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Ambiguous latest snapshot; specify --snapshot-prefix");
    }

    auto & source = selected->second;
    std::optional<SnapshotVersion> source_version;
    for (const auto & [id, path] : source.objects)
    {
        ReadBufferFromFile in(path);
        UInt64 magic;
        readIntBinary(magic, in);
        auto format = isSnapshotFileHeader(magic) ? readSnapshotFormat(in) : SnapshotFormat(SnapshotVersion::V0);
        if (source_version && *source_version != format.version)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mixed snapshot versions in {}", selected->first);
        source_version = format.version;
    }
    if (target_version >= *source_version)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Only snapshot downgrades are allowed (source {}, target {})",
            toString(*source_version),
            toString(target_version));

    auto & identity = source.identity;
    auto config
        = nuraft::cs_new<nuraft::cluster_config>(identity.log_last_index, identity.log_last_index == 0 ? 0 : identity.log_last_index - 1);
    nuraft::snapshot meta(identity.log_last_index, identity.log_last_term, config);
    KeeperSnapshotStore reader(input.string(), meta);
    for (auto & [id, path] : source.objects)
        reader.addObjectPath(id, path);
    KeeperStore store(500);
    reader.loadLatestSnapshot(store, /*require_complete_state=*/true);

    String staging = (output.parent_path() / (output.filename().string() + ".tmp.XXXXXX")).string();
    if (!::mkdtemp(staging.data()))
        throwFromErrno("Cannot create snapshot staging directory", ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR);
    bool published = false;
    SCOPE_EXIT({
        if (!published)
        {
            std::error_code ignored;
            fs::remove_all(staging, ignored);
        }
    });

    meta.set_size(store.getNodesCount());
    KeeperSnapshotStore writer(staging, meta, MAX_OBJECT_NODE_SIZE, SAVE_BATCH_SIZE, target_version);
    writer.init(identity.create_time);
    auto count = writer.createObjects(store, store.getZxid(), store.getSessionIDCounter());
    verifyElements(source.objects, writer.getObjectPaths());
    /// The converted snapshot must still pass the store's own strict load.
    KeeperStore restored(500);
    writer.loadLatestSnapshot(restored, /*require_complete_state=*/true);
    publishDirectory(staging, output.string());
    published = true;
    /// Report the canonical prefix of the object files actually written, so padded input
    /// names (for example term 007) match the output names.
    SnapObject output_identity(identity.create_time, identity.log_last_term, identity.log_last_index, 1);
    auto output_name = output_identity.getObjectName();
    auto output_prefix = output_name.substr(0, output_name.rfind('_'));
    return {
        output_prefix,
        identity.log_last_term,
        identity.log_last_index,
        *source_version,
        target_version,
        source.objects.size(),
        count,
        output.string()};
}

}
