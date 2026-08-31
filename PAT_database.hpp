/**
 * @file PAT_database.hpp
 * @brief Minimal SQLite C/C++ API Wrapper & Pipeline Library for PAT Telemtery Database(s)
 * @authors Jumana Schmidt
 * Updated: 08-30-2026
 * 
 * 
 *  ┌ Rx ──────────────────────────────────────┐
    │                                          │
    │┌────────────┐  ┌──────┐                  │
    ││ Inner Loop ├─▶│ Ring ├┐                 │
    │└────────────┘  └──────┘│  ┌─────────────┐│
    │                        ├─▶│ Local SQLite│├┐
    │┌────────────┐  ┌──────┐│  └─────────────┘││
    ││ Outer Loop ├─▶│ Ring ├┘                 ││      ┌ Data Server ───────────────────────────────────────────────────┐
    │└────────────┘  └──────┘                  ││      │                                          ┌────────────────────┐│
    └──────────────────────────────────────────┘│Wifi  │┌───────────────┐    ┌───────────────┐    │ Data Visualization ││
                                                ├─────▶││ Python Server ├───▶│ Remote SQLite ├───▶│       Server       ││
    ┌ Tx ──────────────────────────────────────┐│      │└───────────────┘    └───────────────┘    └────────────────────┘│
    │                                          ││      └────────────────────────────────────────────────────────────────┘
    │┌────────────┐  ┌──────┐                  ││
    ││ Inner Loop ├─▶│ Ring ├┐                 ││
    │└────────────┘  └──────┘│  ┌─────────────┐││
    │                        ├─▶│ Local SQLite│├┘
    │┌────────────┐  ┌──────┐│  └─────────────┘│
    ││ Outer Loop ├─▶│ Ring ├┘                 │
    │└────────────┘  └──────┘                  │
    └──────────────────────────────────────────┘
 
 * 
 * /// NOTE: Forwarder python script to main server/pi not included 
 * 
 */


#ifndef PAT_DATABASE
#define PAT_DATABASE

#include <stdint.h>
#include <stdlib.h>
#include <stddef.h>
#include <sqlite3.h>

#include <array>
#include <cmath>
#include <atomic>
#include <chrono>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <time.h>

#define PUSH_BATCH_SIZE     512
#define RINGBUFF_SIZE       32768       // ring buffer size must be a power of 2
#define FLUSH_INTERVAL_MS   20          // database thread sleep between drains

/// @brief Wall clock in nanoseconds -- for the time_utc_ns column.
inline sqlite3_int64 nowUtcNs(){
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<sqlite3_int64>(ts.tv_sec) * 1000000000LL + ts.tv_nsec;
}

enum class DatabaseLocation : uint8_t {
    TX, 
    RX, 
    MAIN
};

enum class SQLiteDataType : uint8_t{
    TYPE_INT,               // SQLite data type #1 (only 5 types)
    TYPE_REAL,              // #2
    TYPE_TEXT,              // #3
    TYPE_BLOB,              // #4
    TYPE_NULL               // #5

};

/// WARNING: Blob (const void* data;) & Text (const char* text;) datatypes are just pointers to memory and needs to be valid/managed
struct SQLiteEntity {
    SQLiteDataType type;
    const char* name;                   // Telemetry metric entity name/column in db (ex. errorX)

    union {
        sqlite3_int64 integer;          // Metric value (type #1)
        double real;                    // (#2)
        const char* text;               // (#3)

        struct {
            const void* data;
            sqlite3_uint64 size;
        } blob;                         // (#4)       
    } value;
    // NULL (#5)
};
 
enum class TelemetryTable : uint8_t {   // Control loop: db table name
    Inner,
    Outer
};

struct TelemetryPrimaryRowKey           // Unique row identifier (composite primary key): "PRIMARY KEY(node_type, instance_id, inner_loop_count)" 
{
    DatabaseLocation nodeType;          // Storage location : RX, TX, MAIN        
    sqlite3_int64 instanceId;           // Testing instance #   (UNIQUE)
    sqlite3_int64 loopCount;            // Control loop count # (UNIQUE)
};

struct TelemetryData {              // Single telemtry metric in database:
    SQLiteEntity field;             // SQLite object (metric/column name, value, & data type)
    TelemetryTable table;           // Which table it belongs to: outer or inner loop

    TelemetryPrimaryRowKey rowIdx;  // row value (node_type, instance_id, inner_loop_count)
};

/**
 * @brief Single Producer Single Consumer (SPSC) Ring Buffer/Queue for local inner and outer control loops
 * NOTE: Strict ownership indices & size avoid mutex locks, semaphores, or any hangs w/ multiple threads. FIFO
 *      There is no deleting data, only overwritten by write pointer. Unread data is never overwritten.
 *      Main alg is next = (write + 1) % size or next = (read + 1) % size. (ex. 4 % 5 = slot 4, and 5 % 5 = slot 0. 
 *      Modulo % is original alg to make the indices wrap around back to 0 when it hits the end (size). % takes 40 
 *      CPU cycles, but bitwise & takes 1 cycle.
 */

 class RingBuffer
 {
 private:
    static constexpr int size = RINGBUFF_SIZE;      // ring buffer size must be a power of 2
    static constexpr int mask = size - 1;

    std::array<TelemetryData, size> data;

    alignas(64) std::atomic<int> readIdx = 0;      // read Head: owned by database thread /// NOTE: alignas keeps frequently written variable on memory address divisible by 64 (faster)
    // int readIdxCache = 0;                          // private stale copy

    alignas(64) std::atomic<int> writeIdx = 0;     // write Tail: owned by PAT thread
    // int writeIdxCache = 0;
    
    alignas(64) std::atomic<unsigned int> droppedCount{0};

 public:
    bool empty() const{
        return readIdx.load(std::memory_order_acquire) == writeIdx.load(std::memory_order_acquire);
    }


    bool pushRingBuff(const TelemetryData& value){                      // PAT control thread
        const int write = writeIdx.load(std::memory_order_relaxed);     // curr write tail idx
        const int next  = (write + 1) & mask;                           // ring buffer definition: wrap index back around to 0
 
        if(next == readIdx.load(std::memory_order_acquire)){            // full buffer: write tail = read head
            droppedCount.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
 
        data[write] = value;
        writeIdx.store(next, std::memory_order_release);                // release publishes the row
        return true;
    }

    bool popRingBuff(TelemetryData& value){                             // database control thread
        const int read = readIdx.load(std::memory_order_relaxed);       // curr write tail idx
 
        if(read == writeIdx.load(std::memory_order_acquire)){           // empty: head caught tail
            return false;
        }
 
        value = data[read];
        readIdx.store((read + 1) & mask, std::memory_order_release);    // frees the slot
        return true;
    }

    /// @brief Fields lost because the database thread fell behind. CHECK THIS AFTER EVERY RUN.
    unsigned int dropped() const noexcept {
        return droppedCount.load(std::memory_order_relaxed);
    }
 }; 

/**
 * @brief Telemetry Database Creation/Management for PAT (FSM, camera, & gimbal)
 * NOTE: RX & TX raspberry pi nodes push data from each inner & outer loops to large ring buffer. A separate thread then pushes
 *       batched data to local database. Python code then pushes to another main server & saves inner & outer loop for each node
 *       to main database.
 */
class TelemetryDatabase
{
private:
    sqlite3* db = nullptr;
    DatabaseLocation node = DatabaseLocation::TX;
    sqlite3_int64 instanceId = 0;
    std::atomic<uint32_t> nonFinite = 0;                                                // NaN/Inf values rejected by pushTelBuff

    RingBuffer innerLoopRing;
    RingBuffer outerLoopRing;

    std::unordered_map<std::string, sqlite3_stmt*> innerStatements;
    std::unordered_map<std::string, sqlite3_stmt*> outerStatements;

    int openDb(const std::string& filepath);
    int closeDb();
    int deleteDb(const std::string& filepath);
    int deleteTable(const std::string& tableName);

    int bindSQLiteEntity(sqlite3_stmt* stmt, int idx, const SQLiteEntity& entity);      // SQLite query helper
    sqlite3_stmt* getMetricStatement(const TelemetryData& data);                        // prepared statement cache helper

public:
    TelemetryDatabase(const std::string& filepathDb, const std::string& filepathDDL);
    ~TelemetryDatabase();

    std::atomic<bool> stopRequested{false};

    int startTelLog();                                              // Loop writing to database from ring buffer queue (calls popTelBuff)
    void stopTelLog();
    
    int initializeSchema(const std:: string& DDLfilepath);
    void setRun(DatabaseLocation nodeType, sqlite3_int64 runId);    // node + instance are constant for a run

    bool pushTelBuff(TelemetryTable table, sqlite3_int64 loopCount, const char* name, sqlite3_int64 value);     // Push data to local ring buffer queue: TYPE INT
    bool pushTelBuff(TelemetryTable table, sqlite3_int64 loopCount, const char* name, double value);            // Push data to local ring buffer queue: TYPE REAL
    int popTelBuff(RingBuffer& ring);                                                                           // Pop data from local ring buffer queue to db
    int upsertMetricData(const TelemetryData& data);                // Edit database: append new data

};

#endif
