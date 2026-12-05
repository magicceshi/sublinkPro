package scheduler

import (
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"sublink/config"
	"sublink/models"
	"sublink/utils"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
)

// DefaultAirportCronExpr 历史默认更新时间表达式（每 12 小时整点）。
// cron 表达式为空或等于该表达式的机场视为“每日随机时刻”模式：
// 每天在配置窗口内随机抽取一个时刻执行一次，每天重新抽取。
// 需要精确按 cron 执行时，请填写其他表达式（例如 0 0,12 * * *）。
const DefaultAirportCronExpr = "0 */12 * * *"

// SchedulerManager 定时任务管理器
type SchedulerManager struct {
	cron          *cron.Cron
	jobs          map[int]cron.EntryID // 存储任务ID和cron EntryID的映射
	nodeCheckJobs map[int]cron.EntryID
	randomTimers  map[int]*time.Timer // 每日随机时刻任务（机场订阅默认更新时间模式）
	mutex         sync.RWMutex
}

// 全局定时任务管理器实例
var globalScheduler *SchedulerManager
var once sync.Once

// GetSchedulerManager 获取全局定时任务管理器实例（单例模式）
func GetSchedulerManager() *SchedulerManager {
	once.Do(func() {
		globalScheduler = &SchedulerManager{
			cron: cron.New(cron.WithParser(cron.NewParser(
				cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow,
			))),
			jobs:         make(map[int]cron.EntryID),
			randomTimers: make(map[int]*time.Timer),
		}
	})
	return globalScheduler
}

// Start 启动定时任务管理器
func (sm *SchedulerManager) Start() {
	sm.cron.Start()
	utils.Info("定时任务管理器已启动")
}

// Stop 停止定时任务管理器
func (sm *SchedulerManager) Stop() {
	sm.cron.Stop()
	utils.Info("定时任务管理器已停止")
}

// ReloadFromDatabase 清空内存中的定时任务并重新从数据库加载。
func (sm *SchedulerManager) ReloadFromDatabase() error {
	sm.mutex.Lock()
	for jobID, entryID := range sm.jobs {
		sm.cron.Remove(entryID)
		delete(sm.jobs, jobID)
	}
	for id, entryID := range sm.nodeCheckJobs {
		sm.cron.Remove(entryID)
		delete(sm.nodeCheckJobs, id)
	}
	for id, timer := range sm.randomTimers {
		timer.Stop()
		delete(sm.randomTimers, id)
	}
	sm.mutex.Unlock()

	return sm.LoadFromDatabase()
}

// LoadFromDatabase 从数据库加载所有启用的定时任务
func (sm *SchedulerManager) LoadFromDatabase() error {

	airports, err := models.ListEnabledAirports()
	if err != nil {
		utils.Error("从数据库加载定时任务失败: %v", err)
		return err
	}
	// 添加所有启用的任务
	for _, airport := range airports {
		err := sm.AddJob(airport.ID, airport.CronExpr, func(id int, url string, subName string) {
			ExecuteSubscriptionTask(id, url, subName)
		}, airport.ID, airport.URL, airport.Name)

		if err != nil {
			utils.Error("添加定时任务失败 - ID: %d, Error: %v", airport.ID, err)
		} else {
			utils.Info("成功添加定时任务 - ID: %d, Name: %s, Cron: %s",
				airport.ID, airport.Name, airport.CronExpr)
		}
	}

	// 加载节点检测策略定时任务
	profiles, err := models.ListEnabledNodeCheckProfiles()
	if err != nil {
		utils.Error("从数据库加载节点检测策略定时任务失败: %v", err)
	} else {
		for _, profile := range profiles {
			if profile.CronExpr == "" {
				continue
			}
			if err := sm.AddNodeCheckProfileJob(profile.ID, profile.CronExpr); err != nil {
				utils.Error("添加节点检测定时任务失败 - ID: %d, Error: %v", profile.ID, err)
			} else {
				utils.Info("成功添加节点检测定时任务 - ID: %d, Name: %s, Cron: %s",
					profile.ID, profile.Name, profile.CronExpr)
			}
		}
	}

	if err := sm.LoadNodeCheckJobs(); err != nil {
		utils.Warn("加载独立检测任务失败: %v", err)
	}

	if err := sm.StartRuleProviderRefreshTask(); err != nil {
		utils.Error("创建规则集定时刷新任务失败: %v", err)
	}

	// 启动 Host 过期清理任务
	if err := sm.StartHostCleanupTask(); err != nil {
		utils.Error("创建Host过期清理任务失败: %v", err)
	}

	// 启动 WebDAV 定时备份任务
	if err := sm.StartWebDAVBackupTask(); err != nil {
		utils.Error("创建 WebDAV 定时备份任务失败: %v", err)
	}
	if err := sm.StartStorageBackupTasks(); err != nil {
		utils.Error("创建存储定时备份任务失败: %v", err)
	}

	return nil
}

// AddJob 添加定时任务
func (sm *SchedulerManager) AddJob(schedulerID int, cronExpr string, jobFunc func(int, string, string), id int, url string, subName string) error {
	// 默认更新时间模式：每天在随机时刻执行一次（每天重新随机）
	if isRandomTimeMode(cronExpr) {
		sm.scheduleRandomTimeJob(schedulerID, url, subName)
		return nil
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	// 清理可能存在的每日随机时刻任务
	if timer, exists := sm.randomTimers[schedulerID]; exists {
		timer.Stop()
		delete(sm.randomTimers, schedulerID)
	}

	// 清理Cron表达式
	cleanCronExpr := cleanCronExpression(cronExpr)

	// 如果任务已存在，先删除
	if entryID, exists := sm.jobs[schedulerID]; exists {
		sm.cron.Remove(entryID)
		delete(sm.jobs, schedulerID)
	}

	// 添加新任务
	entryID, err := sm.cron.AddFunc(cleanCronExpr, func() {
		// 执行完成后记录本次运行时间
		// 执行业务逻辑
		jobFunc(id, url, subName)

		// 计算下次运行时间
		nextTime := sm.getNextRunTime(cleanCronExpr)

		// 更新数据库中的运行时间
		sm.updateRunTime(schedulerID, new(time.Now()), nextTime)
	})

	if err != nil {
		utils.Error("添加定时任务失败 - ID: %d, Cron: %s, Error: %v", schedulerID, cleanCronExpr, err)
		return err
	}

	// 存储任务映射
	sm.jobs[schedulerID] = entryID

	// 计算并设置下次运行时间
	nextTime := sm.getNextRunTime(cleanCronExpr)
	sm.updateRunTime(schedulerID, nil, nextTime)

	utils.Info("成功添加定时任务 - ID: %d, Cron: %s, 下次运行: %v", schedulerID, cleanCronExpr, nextTime)

	return nil
}

// RemoveJob 删除定时任务
func (sm *SchedulerManager) RemoveJob(schedulerID int) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	if entryID, exists := sm.jobs[schedulerID]; exists {
		sm.cron.Remove(entryID)
		delete(sm.jobs, schedulerID)
		utils.Info("成功删除定时任务 - ID: %d", schedulerID)
	}
	if timer, exists := sm.randomTimers[schedulerID]; exists {
		timer.Stop()
		delete(sm.randomTimers, schedulerID)
		utils.Info("成功删除每日随机时刻任务 - ID: %d", schedulerID)
	}
}

// UpdateJob 更新定时任务
func (sm *SchedulerManager) UpdateJob(schedulerID int, cronExpr string, enabled bool, url string, subName string) error {
	if !enabled {
		sm.RemoveJob(schedulerID)
		sm.mutex.Lock()
		defer sm.mutex.Unlock()
		// 如果禁用，清除下次运行时间
		sm.updateRunTime(schedulerID, nil, nil)
		utils.Info("任务已禁用 - ID: %d", schedulerID)
		return nil
	}

	// 默认更新时间模式：每天在随机时刻执行一次（每天重新随机）
	if isRandomTimeMode(cronExpr) {
		sm.scheduleRandomTimeJob(schedulerID, url, subName)
		return nil
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	// 清理可能存在的每日随机时刻任务
	if timer, exists := sm.randomTimers[schedulerID]; exists {
		timer.Stop()
		delete(sm.randomTimers, schedulerID)
	}

	// 清理Cron表达式，去除多余空格
	cleanCronExpr := cleanCronExpression(cronExpr)

	// 先删除旧任务
	if entryID, exists := sm.jobs[schedulerID]; exists {
		sm.cron.Remove(entryID)
		delete(sm.jobs, schedulerID)
	}

	entryID, err := sm.cron.AddFunc(cleanCronExpr, func() {
		// 执行完成后记录本次运行时间
		ExecuteSubscriptionTask(schedulerID, url, subName)

		// 计算下次运行时间
		nextTime := sm.getNextRunTime(cleanCronExpr)

		// 更新数据库中的运行时间
		sm.updateRunTime(schedulerID, new(time.Now()), nextTime)
	})

	if err != nil {
		utils.Error("更新定时任务失败 - ID: %d, Cron: %s, Error: %v", schedulerID, cleanCronExpr, err)
		return err
	}

	sm.jobs[schedulerID] = entryID

	// 计算并设置下次运行时间
	nextTime := sm.getNextRunTime(cleanCronExpr)
	sm.updateRunTime(schedulerID, nil, nextTime)

	utils.Info("成功更新定时任务 - ID: %d, Cron: %s, 下次运行: %v", schedulerID, cleanCronExpr, nextTime)

	return nil
}

// cleanCronExpression 清理Cron表达式中的多余空格
func cleanCronExpression(cronExpr string) string {
	// 去除首尾空格
	cleaned := strings.TrimSpace(cronExpr)
	// 使用正则表达式将多个连续空格替换为单个空格
	re := regexp.MustCompile(`\s+`)
	cleaned = re.ReplaceAllString(cleaned, " ")
	return cleaned
}

// isRandomTimeMode 判断机场是否使用“每日随机时刻”模式：
// cron 表达式为空或等于历史默认值（0 */12 * * *）时启用；
// 自定义 cron 表达式仍按原样精确调度。
func isRandomTimeMode(cronExpr string) bool {
	c := cleanCronExpression(cronExpr)
	return c == "" || c == DefaultAirportCronExpr
}

// parseHHMM 把 "HH:MM" 解析为当日分钟数 [0, 1439]，非法时回退默认值
func parseHHMM(s string, def int) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return def
	}
	parts := strings.Split(s, ":")
	if len(parts) != 2 {
		return def
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return def
	}
	return h*60 + m
}

// randomWindowMinutes 返回配置的随机时间窗口 [start, end]（当日分钟数，含端点）
func randomWindowMinutes() (int, int) {
	cfg := config.Get()
	start := parseHHMM(cfg.AirportUpdateRandomWindowStart, 0)
	end := parseHHMM(cfg.AirportUpdateRandomWindowEnd, 23*60+59)
	if end < start {
		start, end = end, start
	}
	return start, end
}

// nextRandomRunTime 计算“每日随机时刻”的下次运行时间：
// 在配置窗口内均匀抽取一个当日时刻，每天重新抽取；
// 当天已运行过、或抽取的时刻已过，则安排到明天（重新抽取）。
func nextRandomRunTime(lastRun *time.Time) *time.Time {
	start, end := randomWindowMinutes()
	now := time.Now()
	span := end - start + 1
	draw := func(day time.Time) time.Time {
		offset := start + rand.Intn(span)
		return time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, day.Location()).
			Add(time.Duration(offset) * time.Minute)
	}

	t := draw(now)
	alreadyRanToday := lastRun != nil &&
		lastRun.Year() == now.Year() && lastRun.YearDay() == now.YearDay()
	if alreadyRanToday || !t.After(now) {
		t = draw(now.AddDate(0, 0, 1))
	}
	return &t
}

// scheduleRandomTimeJob 注册/重注册“每日随机时刻”任务（自动清理旧任务）
func (sm *SchedulerManager) scheduleRandomTimeJob(schedulerID int, url string, subName string) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	// 清理可能存在的旧 cron 任务
	if entryID, exists := sm.jobs[schedulerID]; exists {
		sm.cron.Remove(entryID)
		delete(sm.jobs, schedulerID)
	}

	// 参考上次运行时间，保证每天只运行一次
	var lastRun *time.Time
	if airport, err := models.GetAirportByID(schedulerID); err == nil {
		lastRun = airport.LastRunTime
	}
	next := nextRandomRunTime(lastRun)
	sm.registerRandomTimerLocked(schedulerID, url, subName, next, lastRun)
}

// registerRandomTimerLocked 按给定时刻注册一次性定时器（调用方需持有锁）。
// 到达时刻后执行订阅更新，并为明天重新随机抽取时刻（每天重新随机）。
func (sm *SchedulerManager) registerRandomTimerLocked(schedulerID int, url string, subName string, next *time.Time, lastRun *time.Time) {
	// 清理旧定时器
	if timer, exists := sm.randomTimers[schedulerID]; exists {
		timer.Stop()
		delete(sm.randomTimers, schedulerID)
	}

	delay := time.Until(*next)
	if delay < 0 {
		delay = 0
	}
	sm.randomTimers[schedulerID] = time.AfterFunc(delay, func() {
		ExecuteSubscriptionTask(schedulerID, url, subName)

		now := time.Now()
		nextNext := nextRandomRunTime(&now) // 每天重新随机
		sm.updateRunTime(schedulerID, &now, nextNext)

		sm.mutex.Lock()
		sm.registerRandomTimerLocked(schedulerID, url, subName, nextNext, &now)
		sm.mutex.Unlock()
	})

	sm.updateRunTime(schedulerID, lastRun, next)
	utils.Info("注册每日随机时刻任务 - ID: %d, Name: %s, 下次运行: %v", schedulerID, subName, next)
}

// getNextRunTime 计算下次运行时间
func (sm *SchedulerManager) getNextRunTime(cronExpr string) *time.Time {
	// 清理Cron表达式
	cleanCronExpr := cleanCronExpression(cronExpr)

	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	schedule, err := parser.Parse(cleanCronExpr)
	if err != nil {
		utils.Warn("解析Cron表达式失败: %s, Error: %v", cleanCronExpr, err)
		return nil
	}

	return new(schedule.Next(time.Now()))
}

// updateRunTime 更新数据库中的运行时间
func (sm *SchedulerManager) updateRunTime(schedulerID int, lastRun, nextRun *time.Time) {
	go func() {
		airport, err := models.GetAirportByID(schedulerID)
		if err != nil {
			utils.Error("获取机场失败 - ID: %d, Error: %v", schedulerID, err)
			return
		}

		err = airport.UpdateRunTime(lastRun, nextRun)
		if err != nil {
			utils.Error("更新运行时间失败 - ID: %d, Error: %v", schedulerID, err)
		}
	}()
}

// ============================================================
// 节点检测策略任务管理
// ============================================================

// nodeCheckJobIDOffset 节点检测策略任务ID偏移量，用于区分机场任务
const nodeCheckJobIDOffset = 1000000

// AddNodeCheckProfileJob 添加节点检测策略定时任务
func (sm *SchedulerManager) AddNodeCheckProfileJob(profileID int, cronExpr string) error {
	return sm.UpdateNodeCheckProfileJob(profileID, cronExpr, true)
}

// RemoveNodeCheckProfileJob 删除节点检测策略定时任务
func (sm *SchedulerManager) RemoveNodeCheckProfileJob(profileID int) {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	jobID := nodeCheckJobIDOffset + profileID

	if entryID, exists := sm.jobs[jobID]; exists {
		sm.cron.Remove(entryID)
		delete(sm.jobs, jobID)
		utils.Info("成功删除节点检测定时任务 - ProfileID: %d", profileID)
	}
}

// UpdateNodeCheckProfileJob 更新节点检测策略定时任务
func (sm *SchedulerManager) UpdateNodeCheckProfileJob(profileID int, cronExpr string, enabled bool) error {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()
	jobID := nodeCheckJobIDOffset + profileID
	old, exists := sm.jobs[jobID]
	clean := cleanCronExpression(cronExpr)
	var next *time.Time
	if enabled && clean != "" && !models.IsDemoMode() {
		entry, err := sm.cron.AddFunc(clean, func() {
			profile, err := models.GetNodeCheckProfileByID(profileID)
			if err != nil || !profile.Enabled {
				return
			}
			ExecuteNodeCheckWithProfile(profileID, nil, models.TaskTriggerScheduled)
			latest, err := models.GetNodeCheckProfileByID(profileID)
			if err == nil && latest.Enabled {
				if err := latest.UpdateNextRunTime(sm.getNextRunTime(latest.CronExpr)); err != nil {
					utils.Warn("推进检测计划时间失败: %v", err)
				}
			}
		})
		if err != nil {
			return err
		}
		if exists {
			sm.cron.Remove(old)
		}
		sm.jobs[jobID] = entry
		next = sm.getNextRunTime(clean)
	} else if exists {
		sm.cron.Remove(old)
		delete(sm.jobs, jobID)
	}
	profile, err := models.GetNodeCheckProfileByID(profileID)
	if err != nil {
		return err
	}
	return profile.UpdateRunTime(profile.LastRunTime, next)
}
