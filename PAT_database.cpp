/**
 * @file PAT_database.cpp
 * @brief Minimal SQLite C/C++ API Wrapper & Pipeline Library for PAT Telemtery Database(s)
 * @authors Jumana Schmidt
 * Updated: 08-30-2026
 * 
 * 
 * 
 */

 #include "telemetry.hpp"

TelemetryDatabase::TelemetryDatabase(const std::string& filepathDb, const std::string& filepathDDL)
{
    int sqlStatus = openDb(filepathDb);
    if(sqlStatus != SQLITE_OK){
        std::cerr << "Error: Failed to open database at " << filepathDb << "\n" << "SQL Error:" << sqlStatus << std::endl;
        return;
    }
    sqlite3_exec(db, "PRAGMA journal_mode=WAL;" "PRAGMA synchronous=NORMAL;" "PRAGMA temp_store=MEMORY;", nullptr, nullptr, nullptr);
    sqlite3_busy_timeout(db, 5000);   // don't fail when Python holds a read lock

    initializeSchema(filepathDDL);
}

TelemetryDatabase::~TelemetryDatabase()
{
    for(auto& kv : innerStatements) sqlite3_finalize(kv.second);            // statements must be finalized before close, or sqlite3_close returns SQLITE_BUSY
    for(auto& kv : outerStatements) sqlite3_finalize(kv.second);
    innerStatements.clear();
    outerStatements.clear();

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
    switch(entity.type)
    {
        case SQLiteDataType::TYPE_INT:
            return sqlite3_bind_int64(stmt, idx, entity.value.integer);

        case SQLiteDataType::TYPE_REAL:
            return sqlite3_bind_double(stmt, idx, entity.value.real);

        case SQLiteDataType::TYPE_TEXT:
            return sqlite3_bind_text(stmt, idx, entity.value.text, -1, SQLITE_TRANSIENT);

        case SQLiteDataType::TYPE_BLOB:
            return sqlite3_bind_blob64(stmt, idx, entity.value.blob.data, entity.value.blob.size, SQLITE_TRANSIENT);

        case SQLiteDataType::TYPE_NULL:
            return sqlite3_bind_null(stmt, idx);
    }

    return SQLITE_MISUSE;
}

/// @brief Return the cached prepared statement for this metric, building it on first use.
/// @param data : Telemetry metric (its name + table select the statement)
/// @return Prepared statement, or nullptr if preparation failed
sqlite3_stmt* TelemetryDatabase::getMetricStatement(const TelemetryData& data){
    // ------- Convert enum values to sqlite readable string ------------
    const char* tableName;                          // For composite primary key/row's name
    const char* loopName;

    std::unordered_map<std::string, sqlite3_stmt*>* cache;

    if(data.table == TelemetryTable::Inner){
        tableName = "InnerLoopTel";
        loopName  = "inner_loop_count";
        cache     = &innerStatements;
    } else {
        tableName = "OuterLoopTel";
        loopName  = "outer_loop_count";
        cache     = &outerStatements;
    }

    // Check whether this metric already has a prepared statement
    auto it = cache->find(data.field.name);
    if(it != cache->end()){
        return it->second;
    }

    // First time we've seen this metric: build and prepare its SQL once.
    // Insert a new row if necessary; if the row exists, only fill this field if NULL.
    std::string sql =
        "INSERT INTO \"" + std::string(tableName) +
        "\" (\"node_type\", \"instance_id\", \"" + loopName + "\", \"" + data.field.name +
        "\") VALUES (?, ?, ?, ?) "
        "ON CONFLICT(\"node_type\", \"instance_id\", \"" + loopName +
        "\") DO UPDATE SET \"" + data.field.name + "\" = excluded.\"" + data.field.name +
        "\" WHERE \"" + data.field.name + "\" IS NULL;";

    sqlite3_stmt* stmt = nullptr;
    int status = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr);

    if(status != SQLITE_OK){
        std::cerr << "Error: prepare failed for \"" << data.field.name << "\": " << sqlite3_errmsg(db) << std::endl;
        return nullptr;
    }

    (*cache)[data.field.name] = stmt;
    return stmt;
}

/// @brief Append (UPDATE) or Create (INSERT) new row: add new data to existing telemetry metric's database entity (ex. errorX) or create new entity
/// @param data : Existing telemetry metric/column in database
/// @return SQLite status code
int TelemetryDatabase::upsertMetricData(const TelemetryData& data){
    
    if(db == nullptr || data.field.name == nullptr){
        return SQLITE_MISUSE;
    }

    // Convert node enum to database TEXT
    const char* nodeName;

    switch(data.rowIdx.nodeType)
    {
        case DatabaseLocation::TX:   nodeName = "TX";   break;
        case DatabaseLocation::RX:   nodeName = "RX";   break;
        case DatabaseLocation::MAIN: nodeName = "MAIN"; break;
        default: return SQLITE_MISUSE;
    }

    sqlite3_stmt* stmt = getMetricStatement(data);
    if(stmt == nullptr){
        return sqlite3_errcode(db);
    }

    // statements are reused
    sqlite3_reset(stmt);
    sqlite3_clear_bindings(stmt);

    int status = sqlite3_bind_text(stmt, 1, nodeName, -1, SQLITE_STATIC);       // #1 node_type
    if(status != SQLITE_OK){ sqlite3_reset(stmt); return status; }

    status = sqlite3_bind_int64(stmt, 2, data.rowIdx.instanceId);               // #2 instance_id
    if(status != SQLITE_OK){ sqlite3_reset(stmt); return status; }

    status = sqlite3_bind_int64(stmt, 3, data.rowIdx.loopCount);                // #3 loop_count
    if(status != SQLITE_OK){ sqlite3_reset(stmt); return status; }

    status = bindSQLiteEntity(stmt, 4, data.field);                             // #4 telemetry value
    if(status != SQLITE_OK){ sqlite3_reset(stmt); return status; }

    status = sqlite3_step(stmt);
    sqlite3_reset(stmt);                                                         // reuse stmt & don't finalize

    return status == SQLITE_DONE ? SQLITE_OK : status;
}

/// @brief Initialize the node & test instance for this run. Call once before logging starts.
void TelemetryDatabase::setRun(DatabaseLocation nodeType, sqlite3_int64 runId){
    node = nodeType;
    instanceId = runId;
}

/// @brief Producer: Push telemetry into its corresponding control loop ring buffer /// WARNING: Only can push datatype INT or NULL
/// @return true = queued; false = buffer full
bool TelemetryDatabase::pushTelBuff(TelemetryTable table, sqlite3_int64 loopCount, const char* name, sqlite3_int64 value){
    TelemetryData d{};
    d.table               = table;
    d.rowIdx.nodeType     = node;
    d.rowIdx.instanceId   = instanceId;
    d.rowIdx.loopCount    = loopCount;
    d.field.name          = name;
    d.field.type          = SQLiteDataType::TYPE_INT;
    d.field.value.integer = value;

    return (table == TelemetryTable::Inner ? innerLoopRing : outerLoopRing).pushRingBuff(d);
}

/// @brief Producer: Push telemetry into its corresponding control loop ring buffer /// WARNING: Only can push datatype REAL or NULL
/// @return true = queued; false = buffer full, or value was NaN/Inf
bool TelemetryDatabase::pushTelBuff(TelemetryTable table, sqlite3_int64 loopCount, const char* name, double value){
    if(!std::isfinite(value)){
        nonFinite.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    TelemetryData d{};
    d.table             = table;
    d.rowIdx.nodeType   = node;
    d.rowIdx.instanceId = instanceId;
    d.rowIdx.loopCount  = loopCount;
    d.field.name        = name;
    d.field.type        = SQLiteDataType::TYPE_REAL;
    d.field.value.real  = value;

    return (table == TelemetryTable::Inner ? innerLoopRing : outerLoopRing).pushRingBuff(d);
}

/// @brief Consumer: Push a batch of telemetry data from inner & outer loop queues to the server's database. Python script pushes TX/RX database to main server.
/// @param ring : Ring buffer 
int TelemetryDatabase::popTelBuff(RingBuffer& ring){
    if(db == nullptr) return -SQLITE_MISUSE;
    TelemetryData data;
    int count = 0;

    if (ring.empty()) {
        return 0;
    }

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
    if(db == nullptr){
        return SQLITE_MISUSE;
    }

    // NOTE: do NOT reset stopRequested here
    // this thread is scheduled, resetting it means the loop never exits and join() hangs.

    while(!stopRequested.load(std::memory_order_acquire)){
        int inner = popTelBuff(innerLoopRing);
        int outer = popTelBuff(outerLoopRing);

        // Log and keep going. A transient SQLITE_BUSY must not end telemetry
        // for the whole run.
        if(inner < 0 || outer < 0){
            std::cerr << "Error: telemetry write failed: " << sqlite3_errmsg(db) << std::endl;
        }

        // Keep draining immediately if either ring supplied a complete batch
        if(inner < PUSH_BATCH_SIZE && outer < PUSH_BATCH_SIZE){
            std::this_thread::sleep_for(std::chrono::milliseconds(FLUSH_INTERVAL_MS));
        }
    }

    // Final drain
    while(true){
        int inner = popTelBuff(innerLoopRing);
        int outer = popTelBuff(outerLoopRing);

        if(inner <= 0 && outer <= 0){
            break;
        }
    }

    std::fprintf(stderr, "[telemetry] dropped: inner=%u outer=%u non-finite=%u\n", innerLoopRing.dropped(), outerLoopRing.dropped(), nonFinite.load(std::memory_order_relaxed));
    return SQLITE_OK;
}

/// @brief Request telemetry logging thread shutdown.
void TelemetryDatabase::stopTelLog(){
    stopRequested.store(true, std::memory_order_release);
}

