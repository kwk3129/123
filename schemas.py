"""
19 张 Parquet 列存表的 PyArrow Schema 定义.

设计原则:
- 公共列: record_name (STRING), frame_timestamp_ns (INT64), topic_name (STRING)
- 填充率 > 50% 的字段保留; debug/monitor/internal 字段跳过
- repeated obstacle / trajectory_point -> 展开或统计量
- 枚举 -> INT32
"""

import pyarrow as pa


# —— P0 表 ———————————————————————————————————————————————

T_LOCALIZATION_POSE = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # pose.position
    ("pos_x", pa.float64()),
    ("pos_y", pa.float64()),
    ("pos_z", pa.float64()),
    # pose.orientation
    ("orientation_qx", pa.float64()),
    ("orientation_qy", pa.float64()),
    ("orientation_qz", pa.float64()),
    ("orientation_qw", pa.float64()),
    # heading
    ("heading", pa.float64()),
    # pose.euler_angles
    ("euler_roll", pa.float64()),
    ("euler_pitch", pa.float64()),
    ("euler_yaw", pa.float64()),
    # pose.linear_velocity
    ("vel_x", pa.float64()),
    ("vel_y", pa.float64()),
    ("vel_z", pa.float64()),
    # pose.linear_acceleration_vrf
    ("accel_vrf_x", pa.float64()),
    ("accel_vrf_y", pa.float64()),
    ("accel_vrf_z", pa.float64()),
    # pose.angular_velocity_vrf
    ("angular_vel_vrf_x", pa.float64()),
    ("angular_vel_vrf_y", pa.float64()),
    ("angular_vel_vrf_z", pa.float64()),
    # measurement_time, utm_zone
    ("measurement_time_s", pa.float64()),
    ("utm_zone", pa.int32()),
    # status
    ("motion_status", pa.int32()),
    ("drive_mode", pa.int32()),
    ("fusion_mode", pa.int32()),
    ("pose_precision_level", pa.int32()),
    ("reliable_status", pa.int32())
])

T_PERCEPTION_OBSTACLES = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("obstacle_count", pa.int32()),
    ("vehicle_count", pa.int32()),
    ("pedestrian_count", pa.int32()),
    ("cyclist_count", pa.int32()),
    ("unknown_count", pa.int32()),
    ("nearest_obstacle_dist", pa.float64()),
    ("weather", pa.int32()),
])

T_PERCEPTION_OBSTACLE_DETAIL = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("obstacle_id", pa.int32()),
    # type: VEHICLE=5, PEDESTRIAN=3, BICYCLE=4, etc.
    ("type", pa.int32()),
    # obstacle_type.coarse_type: PEDESTRIAN=0, CYCLIST=1, CAR=2, OTHER=3
    ("coarse_type", pa.int32()),
    # obstacle_type.fine_type
    ("fine_type", pa.int32()),
    ("pos_x", pa.float64()),
    ("pos_y", pa.float64()),
    ("pos_z", pa.float64()),
    ("vel_x", pa.float64()),
    ("vel_y", pa.float64()),
    ("length", pa.float64()),
    ("width", pa.float64()),
    ("height", pa.float64()),
    ("theta", pa.float64()),
    ("confidence", pa.float64()),
    ("tracking_time", pa.float64()),
    ("is_on_road", pa.bool_()),
    ("is_floating", pa.bool_()),
    ("is_collidable", pa.bool_()),
    ("is_model_based", pa.bool_()),
    # polygon_points repeated polygon_point {x, y, z}
    ("polygon_points", pa.list_(pa.struct([
        ("x", pa.float64()),
        ("y", pa.float64()),
        ("z", pa.float64()),
    ]))),
])

T_PLANNING = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("trajectory_type", pa.int32()),
    ("gear", pa.int32()),
    ("total_path_length", pa.float64()),
    ("total_path_time", pa.float64()),
    ("num_trajectory_points", pa.int32()),
    # first trajectory point
    ("first_point_v", pa.float64()),
    ("first_point_a", pa.float64()),
    ("planner_type", pa.int32()),
    ("stop_mode_status", pa.int32()),
    ("is_safe_current", pa.bool_()),
    # full trajectory: list of {x, y, v, a, theta, s}
    ("trajectory_points", pa.list_(pa.struct([
        ("x", pa.float64()),
        ("y", pa.float64()),
        ("v", pa.float64()),
        ("a", pa.float64()),
        ("theta", pa.float64()),
        ("s", pa.float64()),
    ]))),
])

T_PLANNER_RESULT_META = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("longitudinal_clamp_code", pa.int32()),
    ("lateral_clamp_code", pa.int32()),
    # vehicle state at planner time
    ("vehicle_speed", pa.float64()),
    ("vehicle_acceleration", pa.float64()),
    ("vehicle_heading", pa.float64()),
    # local_pose_debug
    ("ego_pos_x", pa.float64()),
    ("ego_pos_y", pa.float64()),
    ("ego_heading_global", pa.float64()),
    # lane change debug
    ("lc_is_lane_change", pa.bool_()),
    ("lc_direction", pa.int32()),
    ("lc_reason_type", pa.int32()),
    ("lc_type", pa.int32()),
    # high negative event meta
    ("hne_distance_to_next_junction", pa.float64()),
    ("hne_is_ego_on_reverse_lane", pa.bool_()),
    ("hne_is_touch_line", pa.bool_()),
    ("hne_touch_line_type", pa.int32()),
    ("hne_is_path_overlap_with_construction_zone", pa.bool_()),
    # learning result
    ("learning_result_planner_type", pa.int32())
])

T_PLANNER_RESULT = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("trajectory_type", pa.int32()),
    ("gear", pa.int32()),
    ("total_path_length", pa.float64()),
    ("total_path_time", pa.float64()),
    ("num_trajectory_points", pa.int32()),
    ("first_point_v", pa.float64()),
    ("first_point_a", pa.float64()),
    ("horn", pa.bool_()),
    ("emergency_light", pa.bool_()),
    ("enable_planning_aeb", pa.bool_()),
    ("enable_brake_prefill", pa.bool_()),
])

T_CANBUS_CHASSIS = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("speed_mps", pa.float32()),
    ("driving_mode", pa.int32()),
    ("gear_location", pa.int32()),
    ("throttle_percentage", pa.float32()),
    ("brake_percentage", pa.float32()),
    ("steering_percentage", pa.float32()),
    ("steering_torque_nm", pa.float32()),
    ("parking_brake", pa.bool_()),
    ("engine_started", pa.bool_()),
    ("battery_soc", pa.float32()),
    ("error_code", pa.int32()),
    # wheel speed (填充率 >50% for most)
    ("wheel_spd_fl", pa.float64()),
    ("wheel_spd_fr", pa.float64()),
    ("wheel_spd_rl", pa.float64()),
    ("wheel_spd_rr", pa.float64()),
])

T_CANBUS_CHASSIS_DETAIL = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("speed_mps", pa.float32()),
    ("driving_mode", pa.int32()),
    ("gear_location", pa.int32()),
    ("throttle_percentage", pa.float32()),
    ("brake_percentage", pa.float32()),
    ("steering_percentage", pa.float32()),
    ("steering_torque_nm", pa.float32()),
    ("parking_brake", pa.bool_()),
    ("engine_started", pa.bool_()),
    ("battery_soc", pa.float32()),
    ("error_code", pa.int32()),
    ("odometer_m", pa.float32()),
    ("left_turn_signal", pa.bool_()),
    ("right_turn_signal", pa.bool_()),
    ("horn_state", pa.bool_()),
    ("hazard_warning_lamp_state", pa.bool_()),
])

T_ONLINE_FUSION_MAP = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # ego 最近车道 lane[0]
    ("lane_id", pa.string()),
    ("lane_type", pa.int32()),
    ("turn", pa.int32()),
    ("area_type", pa.int32()),
    ("speed_limit", pa.float64()),
    ("is_in_junction", pa.bool_()),
    ("junction_id", pa.string()),
    ("lane_count", pa.int32()),
])


# —— P1 表 ———————————————————————————————————————————————

T_CONTROL_ARBITRATION_INFO = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # arbitration_alert.type
    ("alert_type", pa.int32()),
    # monitor_metrics
    ("is_adc_close_to_curb", pa.bool_()),
    ("is_trajectory_valid", pa.bool_()),
    ("is_boundary_collision", pa.bool_()),
    ("is_obstacle_collision", pa.bool_()),
    ("nearest_lateral_diff", pa.float64()),
    ("is_perception_emergency", pa.bool_()),
    ("has_longitudinal_nearby_obstacle", pa.bool_()),
    ("has_lateral_nearby_obstacle", pa.bool_()),
    ("is_red_light_running", pa.bool_()),
    ("speed_in_mps", pa.float64()),
    ("total_obstacle_number", pa.int32()),
    ("pedestrian_number", pa.int32()),
    ("vehicle_number", pa.int32()),
    ("bicycle_number", pa.int32()),
    ("control_latency_in_ms", pa.int32()),
    ("stream_latency_in_ms", pa.int32()),
    ("is_immediate_event", pa.bool_()),
])

T_CONTROL_META = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # driver_result_meta.control_error
    ("heading_error", pa.float64()),
    ("lateral_error", pa.float64()),
    ("station_error", pa.float64()),
    ("speed_error", pa.float64()),
    ("acceleration_error", pa.float64()),
    ("heading_error_rate", pa.float64()),
    ("lateral_error_rate", pa.float64()),
    # driver_result_meta
    ("controller_acceleration", pa.float64()),
    ("acceleration_with_compensation", pa.float64()),
    ("acceleration_command", pa.float64()),
    ("controller_wheel_angle_command", pa.float64()),
    # controller_result_meta
    ("cost", pa.float64()),
    ("is_solved", pa.bool_()),
])

T_PLANNING_EVENT_INFO = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("num_traffic_light_events", pa.int32()),
    ("num_junction_events", pa.int32()),
    ("num_lane_change_events", pa.int32()),
])

T_PLANNING_DEBUG = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("upper_speed_limit", pa.float64()),
    ("num_path_plans", pa.int32()),
    ("num_st_graphs", pa.int32()),
    ("vehicle_state_speed", pa.float64()),
    ("vehicle_state_acceleration", pa.float64()),
    ("vehicle_state_position_x", pa.float64()),
    ("vehicle_state_position_y", pa.float64()),
    ("vehicle_state_heading", pa.float64()),
    ("vehicle_state_signed_curvature", pa.float64()),
    ("vehicle_state_driving_mode", pa.int32()),
    ("vehicle_state_is_stopped", pa.bool_()),
])

T_PREDICTION = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("prediction_obstacle_count", pa.int32()),
])

T_PREDICTION_DETAIL = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("obstacle_id", pa.int32()),
    ("obstacle_type", pa.int32()),
    ("pos_x", pa.float64()),
    ("pos_y", pa.float64()),
    ("theta", pa.float64()),
    ("vel_x", pa.float64()),
    ("vel_y", pa.float64()),
    ("length", pa.float64()),
    ("width", pa.float64()),
    ("height", pa.float64()),
    ("tracking_time", pa.float64()),
    ("confidence", pa.float64()),
    # prediction 轨迹统计量
    ("num_trajectories", pa.int32()),
    ("top_traj_probability", pa.float64()),
    ("is_static", pa.bool_()),
    # trajectories: list of {probability, points as JSON string}
    # points stored as JSON to avoid deeply-nested 3-level struct
    ("trajectories", pa.list_(pa.struct([
        ("probability", pa.float64()),
        ("points_json", pa.string()),
    ]))),
])

T_PERCEPTION_TRAFFIC_LIGHT = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("num_traffic_lights", pa.int32()),
    # 最近（distance最小）信号灯
    ("nearest_light_id", pa.string()),
    ("nearest_light_color", pa.int32()),
    ("nearest_light_status", pa.int32()),
    ("nearest_light_distance", pa.float64()),
    ("nearest_light_countdown", pa.int32()),
    ("nearest_light_turn", pa.int32()),
    ("nearest_light_is_blinking", pa.bool_()),
    ("contain_lights", pa.bool_()),
    ("is_in_daytime", pa.bool_()),
])

T_ROUTING_RESPONSE = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("route_total_m", pa.float64()),
    ("routing_task_id", pa.string()),
    ("num_road_segments", pa.int32()),
    ("routing_name", pa.string()),
    ("search_success", pa.bool_()),
    ("vehicle_speed", pa.float64()),
    ("vehicle_driving_mode", pa.int32()),
    ("vehicle_gear", pa.int32()),
])

T_LOCALIZATION_ODOMETRY = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("measurement_time_s", pa.float64()),
    ("pos_x", pa.float64()),
    ("pos_y", pa.float64()),
    ("pos_z", pa.float64()),
    ("heading", pa.float64()),
    ("vel_x", pa.float64()),
    ("vel_y", pa.float64()),
    ("vel_z", pa.float64()),
    ("motion_status", pa.int32()),
    ("reliable_status", pa.int32()),
    ("is_degenerated_scene", pa.bool_()),
    ("pose_smoothness_x", pa.float64()),
    ("pose_smoothness_y", pa.float64()),
    ("pose_smoothness_z", pa.float64()),
])

T_ARBITRATION_MONITOR_INFO = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    ("is_arbitration_monitor_abnormal", pa.bool_()),
    ("distance_to_destination", pa.float64()),
    ("trajectory_length_in_meter", pa.float64()),
    ("is_trajectory_valid", pa.bool_()),
    ("is_boundary_collision", pa.bool_()),
    ("is_obstacle_collision", pa.bool_()),
    ("nearest_lateral_diff", pa.float64()),
    ("is_perception_emergency", pa.bool_()),
    ("has_longitudinal_nearby_obstacle", pa.bool_()),
    ("has_lateral_nearby_obstacle", pa.bool_()),
    ("is_red_light_running", pa.bool_()),
    ("total_obstacle_number", pa.int32()),
    ("pedestrian_number", pa.int32()),
    ("vehicle_number", pa.int32()),
    ("bicycle_number", pa.int32()),
    ("control_latency_in_ms", pa.int32()),
    ("speed_in_mps", pa.float64()),
])


# —— 事件表 ——————————————————————————————————————————————

# t_event_range: 时间段事件 (scene_track_event, planning_safety_event, narrow_road_event, touch_solid_line_event)
T_EVENT_RANGE = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # 事件来源域: "scene_track"/"planning_safety"/"narrow_road"/"touch_solid_line"
    ("event_domain", pa.string()),
    # 事件类型: source enum int (scene_track) or 0 (others)
    ("event_type", pa.int32()),
    # 时间段 (ns)
    ("start_time_ns", pa.int64()),
    ("end_time_ns", pa.int64()),
    # 附加信息
    ("message", pa.string()),
    # 额外字段 (JSON 序列化)
    ("extra", pa.string()),
])

# t_event_point: 时间点事件 (alert_event, maeb_event, traffic_light_event, intervention_report,
#                              onboard_data_mining_result, custom_tag)
T_EVENT_POINT = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # 事件来源域
    ("event_domain", pa.string()),
    # 事件类型 int
    ("event_type", pa.int32()),
    # 事件发生时间 (ns)
    ("event_time_ns", pa.int64()),
    # 严重级别 (alert level / maeb type / intervention_type 等)
    ("severity", pa.int32()),
    # 事件 ID / key (alert name, mining trigger_key, custom_tag trigger type)
    ("event_id", pa.string()),
    # 描述
    ("message", pa.string()),
    # 额外字段 (JSON)
    ("extra", pa.string()),
])

# t_event_frame: 帧级障碍物事件 (perception_event_info, prediction_event_info)
T_EVENT_FRAME = pa.schema([
    ("record_name", pa.string()),
    ("frame_timestamp_ns", pa.int64()),
    ("topic_name", pa.string()),
    # 事件来源域: "perception"/"prediction"
    ("event_domain", pa.string()),
    # 事件类型 int
    ("event_type", pa.int32()),
    # 事件发生时间 (ns)
    ("event_time_ns", pa.int64()),
    # 障碍物 ID / 类型
    ("obstacle_id", pa.int32()),
    ("obstacle_type", pa.int32()),
    # 状态
    ("status", pa.int32()),
    # 额外字段 (JSON)
    ("extra", pa.string()),
])


# —— 汇总字典 ————————
ALL_TABLES = {

    "t_localization_pose":              T_LOCALIZATION_POSE,

    "t_perception_obstacles":           T_PERCEPTION_OBSTACLES,

    "t_perception_obstacle_detail":     T_PERCEPTION_OBSTACLE_DETAIL,

    "t_planning":                       T_PLANNING,

    "t_planner_result_meta":            T_PLANNER_RESULT_META,

    "t_planner_result":                 T_PLANNER_RESULT,

    "t_canbus_chassis":                 T_CANBUS_CHASSIS,

    "t_canbus_chassis_detail":          T_CANBUS_CHASSIS_DETAIL,

    "t_online_fusion_map":              T_ONLINE_FUSION_MAP,

    "t_control_arbitration_info":       T_CONTROL_ARBITRATION_INFO,

    "t_control_meta":                   T_CONTROL_META,

    "t_planning_event_info":            T_PLANNING_EVENT_INFO,

    "t_planning_debug":                 T_PLANNING_DEBUG,

    "t_prediction":                     T_PREDICTION,

    "t_prediction_detail":              T_PREDICTION_DETAIL,

    "t_perception_traffic_light":       T_PERCEPTION_TRAFFIC_LIGHT,

    "t_routing_response":               T_ROUTING_RESPONSE,

    "t_localization_odometry":          T_LOCALIZATION_ODOMETRY,

    "t_arbitration_monitor_info":       T_ARBITRATION_MONITOR_INFO,

    # 新增事件表

    "t_event_range":                    T_EVENT_RANGE,

    "t_event_point":                    T_EVENT_POINT,

    "t_event_frame":                    T_EVENT_FRAME,

}