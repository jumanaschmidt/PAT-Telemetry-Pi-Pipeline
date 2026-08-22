/**
 * @file PAT_database.cpp
 * @brief Minimal SQLite C/C++ API Wrapper & Pipeline Library for PAT Telemtery Database(s)
 * @authors Jumana Schmidt
 *  Updated: 08-13-2026
 * 
 * 
 * 
 */


// #define TX
// #define RX
// #define MAIN
#define PUSH_BATCH_SIZE     512
#define RINGBUFF_SIZE       4096

#include "PAT_database.hpp"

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


    // std::string tableName;
    // std::string rowName;

    // sqlite3_int64 rowIdx = 0;


};

/**
 * @brief Single Producer Single Consumer (SPSC) Ring Buffer/Queue for local inner and outer control loops
 * NOTE: Strict ownership indices & size avoid mutex locks, semaphores, or any hangs w/ multiple threads. FIFO
 */

 class RingBuffer
 {
 private:
    static constexpr int size = RINGBUFF_SIZE;
    std::array<TelemetryData, size> data;
    alignas(64) std::atomic<int> readIdx = 0;      // write Tail
    alignas(64) std::atomic<int> writeIdx = 0;     // read Head

 public:
    bool pushRingBuff(const TelemetryData& value){
        int write = writeIdx.load(std::memory_order_relaxed);

        int next = (write + 1) % size;

        if(next == readIdx.load(std::memory_order_acquire)){           // full buffer: read head = write tail
            return false;
        }

        data[write] = value;
        writeIdx.store(next, std::memory_order_release);
        return true;
    }

    bool popRingBuff(TelemetryData& value){
        int read = readIdx.load(std::memory_order_relaxed);
        
        if(read == writeIdx.load(std::memory_order_acquire)){          // empty buffer
            return false;
        }

        value = data[read];
        readIdx.store((read + 1) % size, std::memory_order_release);
        return true;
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
    DatabaseLocation node;

    RingBuffer innerLoopRing;
    RingBuffer outerLoopRing;

    // std::queue<SQLiteEntity> innerLoopQueue;
    // std::queue<SQLiteEntity> outerLoopQueue;

    int openDb(const std::string& filepath);
    int closeDb();
    int deleteDb(const std::string& filepath);
    int deleteTable(const std::string& tableName);

    int bindSQLiteEntity(sqlite3_stmt* stmt, int idx, const SQLiteEntity& entity);      // SQLite query helper

public:
    TelemetryDatabase(const std::string& filepathDb, const std::string& filepathDDL);
    ~TelemetryDatabase();
    
    int initializeSchema(const std:: string& DDLfilepath);

    int upsertMetricData(const TelemetryData& data);                // Edit database: append new data
    bool pushTelBuff(const TelemetryData& data);                    // Push data to local ring buffer queue
    int popTelBuff(RingBuffer& ring);                               // Pop data from local ring buffer queue to db
    int startTelLog();                                              // Loop writing to database from ring buffer queue (calls popTelBuff)


};

TelemetryDatabase::TelemetryDatabase(const std::string& filepathDb, const std::string& filepathDDL)
{
    int sqlStatus = openDb(filepathDb);
    if(sqlStatus != SQLITE_OK){
        std::cerr << "Error: Failed to open database at " << filepathDb << "\n" << "SQL Error:" << sqlStatus << std::endl;
    }

    sqlite3_exec(db, "PRAGMA journal_mode=WAL;"
                     "PRAGMA synchronous=NORMAL;"
                     "PRAGMA temp_store=MEMORY;", nullptr, nullptr, nullptr);
    sqlite3_busy_timeout(db, 5000);   // don't fail when Python holds a read lock

    initializeSchema(filepathDDL);
}

TelemetryDatabase::~TelemetryDatabase()
{
    if(db != nullptr){
        closeDb();
        db = nullptr;
    }
}

/// @brief Creates database schema (tables & their respective metric entities) using sql commands in existing DDL file
/// @param DDLfilepath : (ex. "DDL.sql")
int TelemetryDatabase::initializeSchema(const std:: string& DDLfilepath){
    if(db == nullptr) return SQLITE_MISUSE;

    std::ifstream file(DDLfilepath);
    if (!file.is_open()) return SQLITE_CANTOPEN;
    
    std::stringstream buffer;
    buffer << file.rdbuf();
    std::string sql = buffer.str();

    return sqlite3_exec(db, sql.c_str(), nullptr, nullptr, nullptr);

}

/// @brief Open existing database or create one if it doesn't exist. // WARNING: Only open/close a database once
/// @param filepath : path to database file
int TelemetryDatabase::openDb(const std::string& filepath){
    int sqlStatus = sqlite3_open(filepath.c_str(), &db);

    if (sqlStatus != SQLITE_OK)
    {
        sqlite3_close(db);
        db = nullptr;

        return sqlStatus;
    }

    return SQLITE_OK;
}

int TelemetryDatabase::closeDb(){
    return sqlite3_close(db);
}

/// @brief Deletes actual SQLite ".db" file
int TelemetryDatabase::deleteDb(const std::string& filepath){
    if(remove(filepath.c_str()) == 0){
        return SQLITE_OK;
    } else {
        return SQLITE_ERROR;
    }
    // DROP DATABASE IF EXISTS databaseName;
}

int TelemetryDatabase::deleteTable(const std::string& tableName){
    char* errMsg = nullptr;

    if(db == nullptr || tableName.empty()){
        return SQLITE_MISUSE;
    }

    std::string sql = "DROP TABLE IF EXISTS \"" + tableName + "\";";

    int status = sqlite3_exec(
        db,
        sql.c_str(),
        nullptr,
        nullptr,
        &errMsg
    );

    if(status != SQLITE_OK){
        sqlite3_free(errMsg);
        return status;
    }

    return SQLITE_OK;
}

/// @brief (Helper) Bind telemtry field itself to a prepared SQLite statement/query
/// @param stmt : Prepared statement
/// @param idx : Index of the SQL parameter to bind (1, 2, 3, ...).
/// @param entity : Telemetry field containing the SQLite data type and value
/// @return SQLite status code
int TelemetryDatabase::bindSQLiteEntity(sqlite3_stmt* stmt, int idx, const SQLiteEntity& entity){
    switch (entity.type)
    {
        case SQLiteDataType::TYPE_INT:
            return sqlite3_bind_int64(
                stmt,
                idx,
                entity.value.integer
            );

        case SQLiteDataType::TYPE_REAL:
            return sqlite3_bind_double(
                stmt,
                idx,
                entity.value.real
            );

        case SQLiteDataType::TYPE_TEXT:
            return sqlite3_bind_text(
                stmt,
                idx,
                entity.value.text,
                -1,
                SQLITE_TRANSIENT
            );

        case SQLiteDataType::TYPE_BLOB:
            return sqlite3_bind_blob64(
                stmt,
                idx,
                entity.value.blob.data,
                entity.value.blob.size,
                SQLITE_TRANSIENT
            );

        case SQLiteDataType::TYPE_NULL:
            return sqlite3_bind_null(
                stmt,
                idx
            );
    }

    return SQLITE_MISUSE;
}

/// @brief Append (UPDATE) or Create (INSERT) new row: add new data to existing telemetry metric's database entity (ex. errorX) or create new entity
/// @param data : Existing telemetry metric/column in database
/// @return SQLite status code
int TelemetryDatabase::upsertMetricData(const TelemetryData& data){
    
    if(db == nullptr || data.field.name == nullptr){
        return SQLITE_MISUSE;
    }

    // ------- Convert enum values to sqlite readable string ------------
    const char* tableName;                          // For composite primary key/row's name
    const char* loopName;

    switch (data.table)
    {
        case TelemetryTable::Inner:
            tableName = "InnerLoopTel";
            loopName = "inner_loop_count";
            break;

        case TelemetryTable::Outer:
            tableName = "OuterLoopTel";
            loopName = "outer_loop_count";
            break;

        default:
            return SQLITE_MISUSE;
    }


    // Convert node enum to database TEXT
    const char* nodeName;

    switch (data.rowIdx.nodeType)
    {
        case DatabaseLocation::TX:
            nodeName = "TX";
            break;

        case DatabaseLocation::RX:
            nodeName = "RX";
            break;

        case DatabaseLocation::MAIN:
            nodeName = "MAIN";
            break;

        default:
            return SQLITE_MISUSE;
    }


    /// Note: Insert a new row if necessary.
    // If row already exists, only fill this field if it is NULL.
    std::string sql =
        "INSERT INTO \"" + std::string(tableName) + "\" (\"node_type\", \"instance_id\", \"" + loopName + "\", \"" + data.field.name +
        "\") VALUES (?, ?, ?, ?) "

        "ON CONFLICT(\"node_type\", \"instance_id\", \"" + loopName +
        "\") DO UPDATE SET \"" + data.field.name + "\" = excluded.\"" + data.field.name +
        "\" WHERE \"" + data.field.name + "\" IS NULL;";


    sqlite3_stmt* stmt = nullptr;

    int status = sqlite3_prepare_v2(
        db,
        sql.c_str(),
        -1,
        &stmt,
        nullptr
    );
    
    if(status != SQLITE_OK){
        return status;
    }

    // node_type
    status = sqlite3_bind_text(
        stmt,
        1,
        nodeName,
        -1,
        SQLITE_STATIC
    );

    if(status != SQLITE_OK){
        sqlite3_finalize(stmt);
        return status;
    }


    // instance_id
    status = sqlite3_bind_int64(
        stmt,
        2,
        data.rowIdx.instanceId
    );

    if(status != SQLITE_OK){
        sqlite3_finalize(stmt);
        return status;
    }

    // inner_loop_count or outer_loop_count
    status = sqlite3_bind_int64(
        stmt,
        3,
        data.rowIdx.loopCount
    );

    if(status != SQLITE_OK){
        sqlite3_finalize(stmt);
        return status;
    }


    // Actual telemetry metric
    status = bindSQLiteEntity(
        stmt,
        4,
        data.field
    );

    if(status != SQLITE_OK){
        sqlite3_finalize(stmt);
        return status;
    }

    status = sqlite3_step(stmt);
    sqlite3_finalize(stmt);


    return status == SQLITE_DONE ? SQLITE_OK : status;
}

/// @brief Producer: Push telemetry into its corresponding control loop ring buffer.
/// @param data : Telemetry metric to queue.
/// @return true = successful; false if buffer is full.
bool TelemetryDatabase::pushTelBuff(const TelemetryData& data){
    if(data.table == TelemetryTable::Inner){
        return innerLoopRing.pushRingBuff(data);
    }

    return outerLoopRing.pushRingBuff(data);
}

/// @brief Consumer: Push a batch of telemetry data from inner & outer loop queues to the server's database. Python script pushes TX/RX database to main server.
/// @param ring : Ring buffer 
int TelemetryDatabase::popTelBuff(RingBuffer& ring){
    TelemetryData data;
    int count = 0;

    int status = sqlite3_exec(db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr);
    if(status != SQLITE_OK) return -status;

    while(count < PUSH_BATCH_SIZE && ring.popRingBuff(data)){                       // Pop (oldest, single) data point from ring buff queue in batches of PUSH_BATCH_SIZE
        status = upsertMetricData(data);                                            // Save to SQLite db
        if(status != SQLITE_OK){
            sqlite3_exec(db, "ROLLBACK;", nullptr, nullptr, nullptr);
            return -status;
        }
        count++;
    }

    status = sqlite3_exec(db, "COMMIT;", nullptr, nullptr, nullptr);
    if(status != SQLITE_OK){
        sqlite3_exec(db, "ROLLBACK;", nullptr, nullptr, nullptr);
        return -status;
    }
    return count;
}

/// @brief (Separate thread) Write database loop: pop & write ring buffer data to database. /// Note: separate thread from PAT control loops for faster timing
/// @param node 
int TelemetryDatabase::startTelLog(){
    // switch (node){
    //     case TX   :
    //     case RX   :
    //     case MAIN :

    // }

    while(!stopRequested){
        popTelBuff(innerLoopRing);
        popTelBuff(outerLoopRing);
        sleep();
    }
    while(popTelBuff(innerLoopRing) > 0){}
    while(popTelBuff(outerLoopRing) > 0){}
}


