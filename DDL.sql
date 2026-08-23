-- Updated: Aug 22, 2026
-- Author(s): Jumana Schmidt
-- PRAGMA foreign_keys= ON;

CREATE TABLE IF NOT EXISTS ServerNodeType ( -- TX, RX, or main: Which pi is this local database on?
    node_type TEXT NOT NULL PRIMARY KEY CHECK (node_type IN('RX', 'TX', 'MAIN'))
);
INSERT OR IGNORE INTO ServerNodeType(node_type) VALUES ('RX'),('TX'),('MAIN');

CREATE TABLE IF NOT EXISTS TestInstances (                                  -- Testing/runs instances
    instance_id INT NOT NULL,
    node_type TEXT NOT NULL,
    PRIMARY KEY(instance_id, node_type),
    FOREIGN KEY (node_type) REFERENCES ServerNodeType(node_type)
);

CREATE TABLE IF NOT EXISTS InnerLoopTel (   -- fine tracking: PSD=position-sensitive detector via ADS1115 -> control fast-steering mirrors/piezos
    node_type TEXT NOT NULL,
    instance_id INT NOT NULL,
    inner_loop_count INT NOT NULL,          -- # of iterations of inner loop (not in code!!!) 

    piezo_iteration_id INT,                 -- # of piezo loop iterations
    PSD_iteration_id INT,                   -- # of PSD loop iterations

    -- Loop timing --:
    elapsed_us      REAL,     -- `time` in code: us since control loop start
    loop_period_us  REAL,     -- us since the previous inner iteration (1/rate)
    psd_age_us      REAL,     -- us between the PSD sample and this control iteration


    time_utc_ns INTEGER,                    -- wall clock

    beam_locked INT,      -- 0 or 1: PSD detects beam (-1*PSD_sum_x > signal_threshold)

    -- Position (difference) signals -- :
    PSD_X         REAL,      -- volts1 - PSD_x_offset   (X difference signal) (dark-count-corrected X difference signal)
    PSD_Y         REAL,      -- volts0 - PSD_y_offset   (Y difference signal)

    PSD_sumX      REAL,      -- volts3 - PSD_sum_x_offset (X sum = received power proxy)
    PSD_sumY      REAL,      -- volts2 - PSD_sum_y_offset (Y sum)
 
    normX         REAL,      -- normalized actual PSD pos: (PSD_x / PSD_sum_x) * -1
    normY         REAL,      -- PSD_y / PSD_sum_y        : normalized Y position
    PSD_X_setpoint REAL,     -- target pos for PSD (error = normX - setpoint)
    PSD_Y_setpoint REAL,     -- target Y on PSD
 
    errorX        REAL,      -- PID output; pcx.Step(errorX): horizontal PIEZO command (clamped to u_max)
    errorY        REAL,      -- PID output; pcy.Step(errorY): vertical PIEZO command
 
    volts0   REAL,      -- raw ADS1115 voltage, ch0 (val0 * gain_voltage/32767)
    volts1   REAL,      -- ch1
    volts2   REAL,      -- ch2
    volts3   REAL,      -- ch3  

    PRIMARY KEY(node_type, instance_id, inner_loop_count),         -- composite primary key because instance run id # will be the same, but the loop counter keeps incrementing -> could switch out for time?
    FOREIGN KEY (node_type, instance_id) REFERENCES TestInstances(node_type, instance_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idxInner ON InnerLoopTel(instance_id, inner_loop_count, time_utc_ns);     -- time complexity optimization: creates local copy of repeated data (probably already made index on primary key) -> could switch out iteration for time?


CREATE TABLE IF NOT EXISTS OuterLoopTel (   -- coarse tracking: camera detection -> control gimbal via LQG
    node_type TEXT NOT NULL,
    instance_id INT NOT NULL,
    outer_loop_count INT NOT NULL,          -- frame_counts in code; # of iterations of outer loop

    time_utc_ns INTEGER,                    -- wall clock
    -- wall_time INT,
    -- time_us INT,

    -- Loop timing --:
    elapsed_s        REAL,    -- GlobalDuration.count()/1e6 : seconds since capture start
    frame_period_us  REAL,    -- us since the previous frame (1/frame rate)
    mean_fps         REAL,    -- already computed in main2.cpp
    detect_us        REAL,    -- us spent in image processing / target detection
    gimbal_cmd_us    REAL,    -- us spent in the serial write to the gimbal

    camera_locked INT,                      -- (target_sighted in code) 0 or 1: camera detects beam
    acquisition_counter INT,                -- # of frames spent reacquiring (camera detection errors)
    crop INT,                               -- whether detection is searching cropped or full frame?
    land_counter INT,                       -- causes gimbal "kill mode" at 10???                



    camera_x_position REAL,      -- actual/measured camera pixel pos of detected IR laser (camera_x_position/IR_x_val)
    camera_y_position REAL,
    -- ir_x_px REAL,        -- actual/measured camera pixel pos of detected IR laser
    -- ir_y_px REAL,
    x_setpoint REAL,     -- gimbal target
    y_setpoint REAL,
    error_x_deg REAL,    -- pointing (p) error: (error = ir_x_px - setpoint_x)
    error_y_deg REAL,

    u_pan REAL,          -- target pan absolute angle sent to gimbal
    u_tilt REAL,
    -- u_pan_rate REAL,  -- commanded pan rate
    -- u_tilt_rate REAL,

    x_hat_tilt_0    REAL,      -- LQG/Kalman tilt state
    x_hat_tilt_1    REAL,
    x_hat_tilt_2    REAL,
    x_hat_tilt_3    REAL,

    x_hat_pan_0     REAL,
    x_hat_pan_1     REAL,
    x_hat_pan_2     REAL,
    x_hat_pan_3     REAL,

    y_hat_tilt      REAL,      -- actual/measured tilt (Kalman y_hat), scalar
    y_hat_pan       REAL,

    PRIMARY KEY(node_type, instance_id, outer_loop_count),
    FOREIGN KEY (node_type, instance_id) REFERENCES TestInstances(node_type, instance_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idxOuter ON OuterLoopTel(instance_id, outer_loop_count, time_utc_ns); -- time complexity optimization: creates local copy of repeated data (probably already made index on primary key)

-- CREATE TABLE Events IF NOT EXISTS(
--     beam_locked INT      -- 0 or 1: (-1*PSD_x > signal_threshold)
    -- camera_locked INT    -- 0 or 1: camera locked on beam
-- )
