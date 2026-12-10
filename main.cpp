// Standard library facilities used for validation, file persistence, time,
// formatting, error handling, and the in-memory collections in this demo.
#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

// One complete sensor reading and its delivery state.
struct Measurement {
    std::uint32_t record_id{}; // Increasing sequence number used to identify retries.
    std::uint64_t timestamp{}; // Unix time in seconds, used for ordering and intervals.
    float temperature{};       // Simulated temperature in degrees Celsius.
    float humidity{};          // Simulated relative humidity in percent.
    bool is_synced{false};     // True only after the receiver acknowledges this ID.
};

// Convert epoch seconds to the requested, zero-padded UTC timestamp representation.
std::string formatTimestamp(std::uint64_t timestamp) {
    if (timestamp >
        static_cast<std::uint64_t>(std::numeric_limits<std::time_t>::max())) {
        throw std::out_of_range("Timestamp cannot be represented by the system clock.");
    }

    const auto epoch_time = static_cast<std::time_t>(timestamp);
    const std::tm* utc_time = std::gmtime(&epoch_time);
    if (utc_time == nullptr) {
        throw std::runtime_error("Could not format timestamp as UTC.");
    }

    std::ostringstream formatted;
    formatted << std::put_time(utc_time, "%H:%M:%S %d.%m.%Y");
    if (!formatted) {
        throw std::runtime_error("Could not format timestamp as UTC.");
    }
    return formatted.str();
}

// Parse the human-readable UTC timestamp back into epoch seconds for backend use.
std::uint64_t parseFormattedTimestamp(const std::string& timestamp) {
    std::tm parsed{};
    std::istringstream input(timestamp);
    input >> std::get_time(&parsed, "%H:%M:%S %d.%m.%Y");
    if (input.fail() || input.peek() != std::char_traits<char>::eof()) {
        throw std::runtime_error("Invalid formatted timestamp: " + timestamp);
    }

    const int year = parsed.tm_year + 1900;
    const unsigned month = static_cast<unsigned>(parsed.tm_mon + 1);
    const unsigned day = static_cast<unsigned>(parsed.tm_mday);
    const unsigned hour = static_cast<unsigned>(parsed.tm_hour);
    const unsigned minute = static_cast<unsigned>(parsed.tm_min);
    const unsigned second = static_cast<unsigned>(parsed.tm_sec);
    if (year < 1970 || month < 1 || month > 12 || hour > 23 ||
        minute > 59 || second > 59) {
        throw std::runtime_error("Invalid formatted timestamp: " + timestamp);
    }

    constexpr unsigned days_per_month[] = {
        31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool is_leap_year =
        year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    const unsigned max_day =
        days_per_month[month - 1] + (month == 2 && is_leap_year ? 1U : 0U);
    if (day < 1 || day > max_day) {
        throw std::runtime_error("Invalid formatted timestamp: " + timestamp);
    }

    // Convert the Gregorian date to days since 1970-01-01 without local-time/DST rules.
    const int adjusted_year = year - (month <= 2 ? 1 : 0);
    const int era = adjusted_year / 400;
    const unsigned year_of_era =
        static_cast<unsigned>(adjusted_year - era * 400);
    const unsigned adjusted_month = month > 2 ? month - 3 : month + 9;
    const unsigned day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    const unsigned day_of_era =
        year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    const std::int64_t days_since_epoch =
        static_cast<std::int64_t>(era) * 146097 + day_of_era - 719468;
    const auto epoch_seconds =
        static_cast<std::uint64_t>(days_since_epoch) * 86400 +
        hour * 3600 + minute * 60 + second;

    // A round trip rejects non-canonical input such as missing zero padding.
    if (formatTimestamp(epoch_seconds) != timestamp) {
        throw std::runtime_error("Invalid formatted timestamp: " + timestamp);
    }
    return epoch_seconds;
}

// Interface for any measurement provider; hardware sensors can replace the simulator.
class IMeasurementSource {
public:
    virtual ~IMeasurementSource() = default;

    // Produce the next measurement in the source's sequence.
    virtual Measurement generate() = 0;
};

// Interface for persistent storage, separate from the rest of the device logic.
class IMeasurementStorage {
public:
    virtual ~IMeasurementStorage() = default;

    // Add a new record, return records awaiting delivery, and persist ACK status.
    virtual void append(const Measurement& record) = 0;
    virtual std::vector<Measurement> fetchUnsynced() const = 0;
    virtual bool markSynced(std::uint32_t record_id) = 0;

    // Expose the stored records for status reporting and restart checks.
    virtual const std::vector<Measurement>& records() const = 0;
};

// Interface for a link that can connect, disconnect, send records, and await ACKs.
class ISyncTransport {
public:
    virtual ~ISyncTransport() = default;

    // Connection management is abstract so a real BLE stack can replace the mock.
    virtual bool isConnected() const = 0;
    virtual void connect() = 0;
    virtual void disconnect() = 0;

    // Return true only if the receiver acknowledged the record.
    virtual bool sendAndAwaitAck(const Measurement& record,
                                 bool& was_duplicate) = 0;
};

// File-backed implementation of the storage interface.
class StorageManager final : public IMeasurementStorage {
public:
    // Maximum number of records retained in the local buffer by default.
    static constexpr std::size_t default_capacity = 1000;

    // Load the existing file at startup; a missing file means a new empty store.
    explicit StorageManager(std::string file_name,
                            std::size_t capacity = default_capacity)
        : file_name_(std::move(file_name)), capacity_(capacity) {
        if (capacity_ == 0) {
            throw std::invalid_argument("Storage capacity must be greater than zero.");
        }
        load();
    }

    // Continue the sequence after the newest retained record.
    std::uint32_t nextRecordId() const {
        if (records_.empty()) {
            // Start the first sequence at one so zero remains an invalid ID.
            return 1;
        }
        if (records_.back().record_id ==
            std::numeric_limits<std::uint32_t>::max()) {
            throw std::overflow_error("The record ID sequence is exhausted.");
        }
        return records_.back().record_id + 1;
    }

    // Choose a valid starting time for the next simulated sensor sequence.
    std::uint64_t nextTimestamp(std::uint32_t interval_seconds) const {
        if (interval_seconds == 0) {
            throw std::invalid_argument("Sensor interval must be greater than zero.");
        }

        // Calculate a safe timestamp based on the stored history, if any.
        std::uint64_t after_last = 0;
        if (!records_.empty()) {
            if (records_.back().timestamp >
                std::numeric_limits<std::uint64_t>::max() - interval_seconds) {
                throw std::overflow_error("The timestamp sequence is exhausted.");
            }
            after_last = records_.back().timestamp + interval_seconds;
        }

        // Prefer wall-clock time, but explicitly handle unavailable/invalid clocks.
        const std::time_t now = std::time(nullptr);
        if (now == static_cast<std::time_t>(-1) ||
            now <= static_cast<std::time_t>(0)) {
            if (!records_.empty()) {
                // Keep timestamps increasing even when the system clock is unavailable.
                return after_last;
            }
            throw std::runtime_error(
                "System time is unavailable and no prior timestamp can be used.");
        }

        // A clock that moved backwards must not create non-increasing timestamps.
        const auto epoch_seconds = static_cast<std::uint64_t>(now);
        if (records_.empty()) {
            return epoch_seconds;
        }
        return std::max(epoch_seconds, after_last);
    }

    const std::vector<Measurement>& records() const override {
        // Return a read-only view so callers cannot bypass storage validation.
        return records_;
    }

    // Build a snapshot of records eligible for transmission.
    std::vector<Measurement> fetchUnsynced() const override {
        std::vector<Measurement> pending;
        for (const auto& record : records_) {
            if (!record.is_synced) {
                pending.push_back(record);
            }
        }
        return pending;
    }

    // Validate, append, and persist one new measurement.
    void append(const Measurement& record) override {
        // Reject bad sequence, time, or sensor values before changing the store.
        if (record.record_id != nextRecordId()) {
            throw std::invalid_argument("New record ID must be the next sequence ID.");
        }
        if (record.timestamp == 0 ||
            (!records_.empty() &&
             record.timestamp <= records_.back().timestamp)) {
            throw std::invalid_argument(
                "Measurement timestamp must be positive and increasing.");
        }
        if (!std::isfinite(record.temperature) ||
            !std::isfinite(record.humidity)) {
            throw std::invalid_argument("Measurement values must be finite.");
        }

        // Keep enough information to restore the previous in-memory state if saving fails.
        std::optional<std::pair<std::size_t, Measurement>> evicted;
        if (records_.size() == capacity_) {
            // Preserve pending data when possible; if none is synced, warn before
            // dropping the oldest unsynced record to enforce the fixed capacity.
            const auto oldest_synced = std::find_if(
                records_.begin(), records_.end(),
                [](const Measurement& item) { return item.is_synced; });
            const auto position = oldest_synced == records_.end()
                                      ? records_.begin()
                                      : oldest_synced;
            const auto index =
                static_cast<std::size_t>(position - records_.begin());
            evicted = std::make_pair(index, *position);
            records_.erase(position);
            if (!evicted->second.is_synced) {
                std::cerr << "Warning: capacity reached with no synced record to "
                             "evict; dropping oldest unsynced record "
                          << evicted->second.record_id << ".\n";
            }
        }

        records_.push_back(record);
        try {
            // Persist each accepted sample so it survives a simulated restart.
            save();
        } catch (...) {
            // Undo the in-memory append and eviction if persistence did not succeed.
            records_.pop_back();
            if (evicted) {
                records_.insert(records_.begin() +
                                    static_cast<std::ptrdiff_t>(evicted->first),
                                evicted->second);
            }
            throw;
        }
    }

    // Mark one record delivered; return false if it was already marked synchronized.
    bool markSynced(std::uint32_t record_id) override {
        const auto item = std::find_if(
            records_.begin(), records_.end(),
            [record_id](const Measurement& record) {
                return record.record_id == record_id;
            });
        if (item == records_.end()) {
            throw std::out_of_range("Cannot sync a record that is not in storage.");
        }
        if (item->is_synced) {
            return false;
        }

        // Save the ACK state as well, so restart does not resend acknowledged records.
        item->is_synced = true;
        try {
            save();
        } catch (...) {
            // Keep memory consistent with disk if the updated snapshot could not be saved.
            item->is_synced = false;
            throw;
        }
        return true;
    }

private:
    // Split a simple comma-separated row into the fields expected by this CSV format.
    static std::vector<std::string> splitCsvLine(const std::string& line) {
        std::vector<std::string> fields;
        std::istringstream input(line);
        std::string field;
        while (std::getline(input, field, ',')) {
            fields.push_back(field);
        }
        if (!line.empty() && line.back() == ',') {
            fields.emplace_back();
        }
        return fields;
    }

    // Parse one numeric CSV field and reject overflow, trailing text, and non-finite floats.
    template <typename Number>
    static Number parseNumber(const std::string& field, const char* name) {
        if constexpr (!std::is_same_v<Number, float>) {
            if (field.empty() || field.front() == '-') {
                throw std::runtime_error(std::string("Invalid ") + name +
                                         " in storage file: " + field);
            }
        }

        // The standard conversions report how much input they consumed.
        std::size_t parsed = 0;
        try {
            const auto value = [&]() {
                if constexpr (std::is_same_v<Number, float>) {
                    return std::stof(field, &parsed);
                } else {
                    const auto parsed_value = std::stoull(field, &parsed);
                    if (parsed_value > std::numeric_limits<Number>::max()) {
                        throw std::out_of_range("integer is too large");
                    }
                    return static_cast<Number>(parsed_value);
                }
            }();
            if (parsed != field.size()) {
                throw std::runtime_error("trailing characters");
            }
            if constexpr (std::is_same_v<Number, float>) {
                if (!std::isfinite(value)) {
                    throw std::runtime_error("non-finite value");
                }
            }
            return value;
        } catch (const std::exception&) {
            throw std::runtime_error(std::string("Invalid ") + name +
                                     " in storage file: " + field);
        }
    }

    // Restore the CSV snapshot, validating its schema and every measurement.
    void load() {
        std::ifstream input(file_name_);
        if (!input) {
            // Distinguish a missing file (first run) from an inaccessible existing file.
            std::error_code error;
            const bool exists = std::filesystem::exists(file_name_, error);
            if (error) {
                throw std::runtime_error("Could not inspect storage file " +
                                         file_name_ + ": " + error.message());
            }
            if (exists) {
                throw std::runtime_error("Could not open storage file: " + file_name_);
            }
            return;
        }

        // Accept formatted-only rows plus earlier schemas that also stored epoch seconds.
        std::string line;
        if (!std::getline(input, line)) {
            // An existing zero-byte file is equivalent to a new, empty storage file.
            if (input.eof() && !input.bad()) {
                return;
            }
            throw std::runtime_error("Could not read storage header: " + file_name_);
        }
        const bool has_epoch_column =
            line == "record_id,timestamp,timestamp_unix_s,temperature,humidity,is_synced";
        const bool has_standard_columns =
            line == "record_id,timestamp,temperature,humidity,is_synced";
        if (!has_epoch_column && !has_standard_columns) {
            throw std::runtime_error("Invalid CSV header in " + file_name_);
        }

        // Track IDs explicitly and also check that IDs and timestamps increase by row.
        std::unordered_set<std::uint32_t> seen_ids;
        bool needs_timestamp_migration = false;
        std::size_t line_number = 1;
        while (std::getline(input, line)) {
            ++line_number;
            if (line.empty()) {
                continue;
            }
            // Convert each CSV column to a typed value before accepting the record.
            const auto fields = splitCsvLine(line);
            const std::size_t expected_fields = has_epoch_column ? 6 : 5;
            if (fields.size() != expected_fields) {
                throw std::runtime_error("Malformed CSV row at line " +
                                         std::to_string(line_number));
            }

            const auto id = parseNumber<std::uint32_t>(fields[0], "record ID");
            std::uint64_t timestamp = 0;
            if (has_epoch_column) {
                timestamp = parseNumber<std::uint64_t>(fields[2], "timestamp");
                if (fields[1] != formatTimestamp(timestamp)) {
                    throw std::runtime_error(
                        "Invalid formatted timestamp at line " +
                        std::to_string(line_number));
                }
            } else if (fields[1].find(':') != std::string::npos) {
                // New files store only the readable UTC value; parse it for comparisons.
                timestamp = parseFormattedTimestamp(fields[1]);
            } else {
                // Older files stored raw epoch seconds in the same CSV column.
                timestamp = parseNumber<std::uint64_t>(fields[1], "timestamp");
                needs_timestamp_migration = true;
            }
            const std::size_t temperature_index = has_epoch_column ? 3 : 2;
            const auto temperature =
                parseNumber<float>(fields[temperature_index], "temperature");
            const auto humidity =
                parseNumber<float>(fields[temperature_index + 1], "humidity");
            const std::size_t sync_index = temperature_index + 2;
            if (fields[sync_index] != "0" && fields[sync_index] != "1") {
                throw std::runtime_error("Invalid sync status at line " +
                                         std::to_string(line_number));
            }
            if (id == 0 || timestamp == 0 || !seen_ids.insert(id).second ||
                (!records_.empty() &&
                 (id <= records_.back().record_id ||
                  timestamp <= records_.back().timestamp))) {
                throw std::runtime_error(
                    "Record IDs and timestamps must be unique/increasing and valid.");
            }
            records_.push_back(
                {id, timestamp, temperature, humidity, fields[sync_index] == "1"});
        }
        if (!input.eof()) {
            throw std::runtime_error("Error reading storage file: " + file_name_);
        }

        // Enforce the configured bound and rewrite any older CSV schema.
        bool needs_save = has_epoch_column || needs_timestamp_migration;
        if (records_.size() > capacity_) {
            const auto excess = records_.size() - capacity_;
            records_.erase(records_.begin(),
                           records_.begin() + static_cast<std::ptrdiff_t>(excess));
            std::cerr << "Warning: storage file exceeded capacity; discarded "
                      << excess << " oldest record(s).\n";
            needs_save = true;
        }
        if (needs_save) {
            // Rewrite rows using only the readable timestamp in the storage file.
            save();
        }
    }

    // Write a complete replacement snapshot through a temporary file.
    void save() const {
        const std::string temporary_file = file_name_ + ".tmp";
        {
            // Write the header and every retained record into the temporary snapshot.
            std::ofstream output(temporary_file, std::ios::trunc);
            if (!output) {
                throw std::runtime_error("Could not write storage file: " +
                                         temporary_file);
            }
            output << "record_id,timestamp,temperature,humidity,is_synced\n";
            output << std::fixed << std::setprecision(2);
            for (const auto& record : records_) {
                output << record.record_id << ','
                       << formatTimestamp(record.timestamp) << ','
                       << record.temperature << ',' << record.humidity << ','
                       << (record.is_synced ? 1 : 0) << '\n';
            }
            output.close();
            if (!output) {
                std::remove(temporary_file.c_str());
                throw std::runtime_error("Failed while writing storage file: " +
                                         temporary_file);
            }
        }
        // Replace the previous file only after the new snapshot has been fully written.
        if (std::rename(temporary_file.c_str(), file_name_.c_str()) != 0) {
            const std::string reason = std::strerror(errno);
            std::remove(temporary_file.c_str());
            throw std::runtime_error("Could not replace storage file " + file_name_ +
                                     ": " + reason);
        }
    }

    std::string file_name_;            // CSV path used for persistent local storage.
    std::size_t capacity_;             // Maximum number of records held by this store.
    std::vector<Measurement> records_; // Current ordered record buffer.
};

// Deterministic stand-in for a physical temperature/humidity sensor.
class SensorSimulator final : public IMeasurementSource {
public:
    // Initialize the ID, timestamp, and spacing from the loaded storage history.
    SensorSimulator(std::uint32_t first_id, std::uint64_t first_timestamp,
                    std::uint32_t interval_seconds)
        : next_id_(first_id), next_timestamp_(first_timestamp),
          interval_seconds_(interval_seconds) {
        if (interval_seconds_ == 0) {
            throw std::invalid_argument("Sensor interval must be greater than zero.");
        }
        if (next_timestamp_ == 0) {
            throw std::invalid_argument("Initial sensor timestamp must be positive.");
        }
    }

    // Create one repeatable reading, then advance ID and simulated time.
    Measurement generate() override {
        if (id_exhausted_ || next_id_ == 0) {
            throw std::overflow_error("The record ID sequence is exhausted.");
        }
        if (next_timestamp_ >
            std::numeric_limits<std::uint64_t>::max() - interval_seconds_) {
            throw std::overflow_error("The timestamp sequence is exhausted.");
        }

        // Use the sequence ID as input so the demo produces repeatable sensor values.
        const auto reading_number = next_id_;
        const float temperature =
            20.0F + static_cast<float>((reading_number * 7U) % 101U) / 10.0F;
        const float humidity =
            40.0F + static_cast<float>((reading_number * 11U) % 201U) / 10.0F;
        // New samples always begin unsynchronized and are saved before any BLE transfer.
        Measurement record{next_id_, next_timestamp_, temperature, humidity, false};

        // Prevent integer wraparound from reusing an earlier record ID.
        if (next_id_ == std::numeric_limits<std::uint32_t>::max()) {
            id_exhausted_ = true;
        } else {
            ++next_id_;
        }
        // Advance the next sample time by the configured interval.
        next_timestamp_ += interval_seconds_;
        return record;
    }

private:
    std::uint32_t next_id_;          // ID to assign to the next reading.
    std::uint64_t next_timestamp_;   // Timestamp to assign to the next reading.
    std::uint32_t interval_seconds_; // Configured spacing between readings.
    bool id_exhausted_{false};       // Stops generation after the largest ID is used.
};

// Coordinates the source and storage while collecting a requested number of samples.
class LoggingDevice {
public:
    LoggingDevice(IMeasurementSource& source, IMeasurementStorage& storage)
        : source_(source), storage_(storage) {}

    std::vector<Measurement> collect(std::size_t count) {
        // Reserve the result list so collecting does not repeatedly grow its allocation.
        std::vector<Measurement> generated;
        generated.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            // Generate, persist, then report each sample before moving to the next.
            const auto record = source_.generate();
            storage_.append(record);
            generated.push_back(record);
            std::cout << "Collected record " << record.record_id << " at "
                      << formatTimestamp(record.timestamp) << " ("
                      << std::fixed << std::setprecision(1) << record.temperature
                      << " C, " << record.humidity << " %)\n";
        }
        return generated;
    }

private:
    IMeasurementSource& source_;  // Abstract measurement provider.
    IMeasurementStorage& storage_; // Abstract persistent record store.
};

// In-memory receiver that stores each ID once and acknowledges duplicate retries.
class SimulatedMobileApp {
public:
    bool receive(const Measurement& record) {
        // Record IDs make retries idempotent if delivery succeeds but an ACK is lost.
        const bool duplicate = !received_ids_.insert(record.record_id).second;
        if (duplicate) {
            std::cout << "  Receiver recognized duplicate record ID "
                      << record.record_id << "; no second copy stored.\n";
        } else {
            std::cout << "  Receiver stored record ID " << record.record_id << ".\n";
        }
        return duplicate;
    }

private:
    // This set represents the IDs already stored by the app during this process run.
    std::unordered_set<std::uint32_t> received_ids_;
};

// Mock BLE transport: connection state and acknowledgments are simulated in-process.
class SimulatedBleTransport final : public ISyncTransport {
public:
    // Keep a reference to the receiver that will accept the transmitted records.
    explicit SimulatedBleTransport(SimulatedMobileApp& receiver)
        : receiver_(receiver) {}

    bool isConnected() const override {
        // The manager checks this before starting a synchronization pass.
        return connected_;
    }

    void connect() override {
        // A real BLE adapter would initiate a radio connection here.
        connected_ = true;
        std::cout << "BLE: connected.\n";
    }

    void disconnect() override {
        // Mark the simulated link unavailable until the next connect call.
        connected_ = false;
        std::cout << "BLE: disconnected.\n";
    }

    // Configure a deterministic link drop after a specified number of ACKs.
    void dropAfterAcknowledgments(std::optional<std::size_t> count) {
        drop_after_acks_ = count;
        acks_since_drop_config_ = 0;
    }

    // Deliver one record and report whether an ACK was received.
    bool sendAndAwaitAck(const Measurement& record,
                         bool& was_duplicate) override {
        // A disconnected link cannot deliver a record or receive an ACK.
        if (!connected_) {
            return false;
        }
        std::cout << "  BLE TX record ID " << record.record_id << "... ";
        // The configured failure happens before the next receiver ACK is returned.
        if (drop_after_acks_ &&
            acks_since_drop_config_ >= *drop_after_acks_) {
            // Simulate a link failure before this record is acknowledged; it stays pending.
            std::cout << "link dropped before receiver ACK.\n";
            disconnect();
            return false;
        }

        // The receiver stores new IDs once and acknowledges known IDs idempotently.
        was_duplicate = receiver_.receive(record);
        ++acks_since_drop_config_;
        std::cout << "ACK for record ID " << record.record_id;
        if (was_duplicate) {
            std::cout << " (duplicate acknowledged idempotently)";
        }
        std::cout << ".\n";
        return true;
    }

private:
    SimulatedMobileApp& receiver_; // Destination for simulated BLE transmissions.
    bool connected_{false}; // Current simulated link state.
    std::optional<std::size_t> drop_after_acks_; // No value means never drop the link.
    std::size_t acks_since_drop_config_{0}; // ACK count used by the failure simulation.
};

// Summary returned from a sync attempt so scenarios can verify its outcome.
struct SyncResult {
    std::size_t acknowledged{0}; // Number of records ACKed during this attempt.
    std::size_t duplicates{0};   // ACKs for IDs the receiver had already seen.
    std::size_t remaining{0};    // Unsynchronized records left in local storage.
    bool interrupted{false};     // True if the transport failed before an ACK.
};

// Sends stored pending records and updates their durable sync state after ACKs.
class BleSyncManager {
public:
    // Depend on interfaces so storage and transport implementations are replaceable.
    BleSyncManager(IMeasurementStorage& storage, ISyncTransport& transport)
        : storage_(storage), transport_(transport) {}

    SyncResult syncPending(std::size_t batch_size = 3) {
        // Reject invalid call conditions before reading or changing stored records.
        if (!transport_.isConnected()) {
            throw std::logic_error("Cannot sync while BLE is disconnected.");
        }
        if (batch_size == 0) {
            throw std::invalid_argument("BLE batch size must be greater than zero.");
        }

        // Take an ordered snapshot; already acknowledged records are not retransmitted.
        const auto pending = storage_.fetchUnsynced();
        SyncResult result;
        // Split pending records into batches; each record still requires its own ACK.
        for (std::size_t start = 0; start < pending.size(); start += batch_size) {
            const auto end = std::min(start + batch_size, pending.size());
            std::cout << "BLE: sending batch of " << (end - start)
                      << " record(s).\n";
            for (std::size_t i = start; i < end; ++i) {
                bool was_duplicate = false;
                // Stop immediately on link failure; the current and later records stay pending.
                if (!transport_.sendAndAwaitAck(pending[i], was_duplicate)) {
                    // Leave this and all later records unsynced so a reconnect can retry them.
                    result.interrupted = true;
                    result.remaining = storage_.fetchUnsynced().size();
                    return result;
                }

                // Persist synchronization only after the receiver acknowledges this ID.
                storage_.markSynced(pending[i].record_id);
                ++result.acknowledged;
                if (was_duplicate) {
                    // Count retries separately, even though they are valid acknowledgments.
                    ++result.duplicates;
                }
            }
        }
        // Re-query storage so the result reflects the durable sync flags.
        result.remaining = storage_.fetchUnsynced().size();
        return result;
    }

private:
    IMeasurementStorage& storage_;   // Local source of pending records and ACK state.
    ISyncTransport& transport_;      // Connection used to send and await each ACK.
};

// Print a scenario assertion and fail loudly if the observed count is unexpected.
void reportExpectedActual(const std::string& label, std::size_t expected,
                          std::size_t actual) {
    std::cout << label << ": expected=" << expected << ", actual=" << actual
              << (expected == actual ? " [PASS]\n" : " [FAIL]\n");
    if (expected != actual) {
        throw std::runtime_error("Scenario count check failed: " + label);
    }
}

// Read the optional interval argument, defaulting to two simulated seconds per sample.
std::uint32_t parseInterval(int argc, char* argv[]) {
    constexpr std::uint32_t default_interval_seconds = 2;
    if (argc == 1) {
        return default_interval_seconds;
    }
    if (argc != 2) {
        throw std::invalid_argument("Usage: ble_sensor_demo [interval-seconds]");
    }

    // stoull parses the input; the checks reject trailing characters and out-of-range values.
    std::size_t parsed = 0;
    const auto value = std::stoull(argv[1], &parsed);
    if (parsed != std::string(argv[1]).size() || value == 0 ||
        value > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument(
            "Sensor interval must be an integer from 1 to 4294967295 seconds.");
    }
    return static_cast<std::uint32_t>(value);
}

// Show an example wire representation; the demo itself sends typed objects in memory.
void printProtocolExample() {
    std::cout << "Example proposed BLE data format:\n"
              << "  DATA {\"record_id\":42,\"timestamp\":\"19:20:00 15.11.2026\","
                 "\"temperature_c\":24.5,\"relative_humidity_pct\":52.0}\n"
              << "  ACK  {\"ack_record_id\":42,\"status\":\"stored\"}\n"
              << "The simulated receiver uses record_id to identify/reject "
                 "duplicate deliveries.\n";
}

// Run the demo scenarios using a local CSV file as simulated persistent device storage.
int main(int argc, char* argv[]) {
    // The path is relative to the process's current working directory.
    const std::string storage_file = "sensor_storage.txt";

    try {
        // Parse configuration first so invalid arguments stop the demo immediately.
        const auto interval_seconds = parseInterval(argc, argv);
        std::cout << "Sensor interval: " << interval_seconds
                  << " simulated second(s) per record. Storage file: "
                  << storage_file << ".\n";
        printProtocolExample();

        // Share one mock receiver and BLE link across scenarios to demonstrate ID deduplication.
        SimulatedMobileApp receiver;
        SimulatedBleTransport transport(receiver);

        {
            // Scenario 1: generate samples offline, then connect and sync the pending records.
            std::cout << "\n=== Scenario 1: normal offline operation ===\n";
            StorageManager storage(storage_file);
            SensorSimulator sensor(storage.nextRecordId(),
                                   storage.nextTimestamp(interval_seconds),
                                   interval_seconds);
            LoggingDevice device(sensor, storage);
            // Collect while disconnected to demonstrate local offline logging.
            const auto collected = device.collect(5);
            reportExpectedActual("New measurements collected", 5, collected.size());

            // Capture the pending count before sync to compare with the ACK count afterward.
            const auto expected_to_sync = storage.fetchUnsynced().size();
            transport.connect();
            BleSyncManager sync(storage, transport);
            const auto result = sync.syncPending();
            reportExpectedActual("Pending records acknowledged",
                                 expected_to_sync, result.acknowledged);
            reportExpectedActual("Pending records after sync", 0, result.remaining);
            transport.disconnect();
        }

        {
            // Scenario 2: interrupt after several ACKs and then reconnect to finish the transfer.
            std::cout << "\n=== Scenario 2: interrupted transfer and recovery ===\n";
            StorageManager storage(storage_file);
            SensorSimulator sensor(storage.nextRecordId(),
                                   storage.nextTimestamp(interval_seconds),
                                   interval_seconds);
            LoggingDevice device(sensor, storage);
            const auto collected = device.collect(6);
            reportExpectedActual("New measurements collected", 6, collected.size());

            // The configured transport drop occurs only after this many successful ACKs.
            const auto pending_before_transfer = storage.fetchUnsynced().size();
            constexpr std::size_t acknowledgments_before_drop = 3;
            transport.dropAfterAcknowledgments(acknowledgments_before_drop);
            transport.connect();
            BleSyncManager sync(storage, transport);
            // The simulated link drops after three ACKs; only the remaining records retry.
            const auto interrupted = sync.syncPending();
            // Verify the first attempt acknowledged the expected prefix of pending records.
            const auto expected_first_acks =
                std::min(acknowledgments_before_drop, pending_before_transfer);
            reportExpectedActual("Records acknowledged before interruption",
                                 expected_first_acks, interrupted.acknowledged);
            reportExpectedActual(
                "Records remaining after interruption",
                pending_before_transfer - interrupted.acknowledged,
                interrupted.remaining);

            transport.dropAfterAcknowledgments(std::nullopt);
            // Reconnect and sync only records that are still marked unsynced.
            transport.connect();
            const auto recovered = sync.syncPending();
            reportExpectedActual("Remaining records acknowledged after reconnect",
                                 interrupted.remaining, recovered.acknowledged);
            reportExpectedActual("Pending records after recovery", 0,
                                 recovered.remaining);

            // Replay one ID to prove that receiver-side duplicate detection is active.
            if (!collected.empty()) {
                std::cout << "Duplicate-delivery check using record ID "
                          << collected.front().record_id << ":\n";
                bool duplicate = false;
                const bool acked =
                    transport.sendAndAwaitAck(collected.front(), duplicate);
                if (!acked || !duplicate) {
                    throw std::runtime_error(
                        "Receiver did not identify duplicate record ID.");
                }
            }
            transport.disconnect();
        }

        {
            // Scenario 3: write pending samples, destroy the objects, and reload the same file.
            std::cout << "\n=== Scenario 3: restart before synchronization ===\n";
            // Save expected counts before destroying the first storage instance.
            std::size_t expected_restored_records = 0;
            std::size_t expected_restored_pending = 0;
            {
                StorageManager storage(storage_file);
                SensorSimulator sensor(storage.nextRecordId(),
                                       storage.nextTimestamp(interval_seconds),
                                       interval_seconds);
                LoggingDevice device(sensor, storage);
                const auto collected = device.collect(3);
                reportExpectedActual("New measurements collected", 3,
                                     collected.size());
                expected_restored_records = storage.records().size();
                expected_restored_pending = storage.fetchUnsynced().size();
            }

            // Destroying and recreating storage simulates a device restart from the file.
            std::cout << "Device, sensor, and storage objects shut down.\n";
            // Construction reloads the persistent file into a fresh storage object.
            StorageManager restarted_storage(storage_file);
            reportExpectedActual("Records accessible after restart",
                                 expected_restored_records,
                                 restarted_storage.records().size());
            reportExpectedActual("Unsynced records accessible after restart",
                                 expected_restored_pending,
                                 restarted_storage.fetchUnsynced().size());

            // Pending records survived the restart, so reconnect and synchronize them now.
            transport.connect();
            BleSyncManager sync(restarted_storage, transport);
            const auto result = sync.syncPending();
            reportExpectedActual("Restarted records acknowledged",
                                 expected_restored_pending,
                                 result.acknowledged);
            reportExpectedActual("Pending records after restart sync", 0,
                                 result.remaining);
            transport.disconnect();
        }

        // Reaching this point means all expected counts and recovery checks passed.
        std::cout << "\nAll three scenarios completed successfully.\n";
    } catch (const std::exception& error) {
        // Report invalid input, storage failures, and failed scenario checks consistently.
        std::cerr << "Application error: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
