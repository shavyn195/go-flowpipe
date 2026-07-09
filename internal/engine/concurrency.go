package engine

// acquireConcurrency 获取并发槽位。
// 如果未配置信号量（无限并发），返回空 release 函数。
// 仿 go-task 的信号量并发控制，仅约 30 行。
func (e *DAGEngine) acquireConcurrency() func() {
	if e.concurrencySemaphore == nil {
		return func() {}
	}
	e.concurrencySemaphore <- struct{}{}
	return func() {
		<-e.concurrencySemaphore
	}
}

// releaseConcurrency 释放并发槽位（等待依赖时释放，避免死锁）。
//
// 关键设计（来自 go-task runDeps 的精妙之处）：
// 当节点 A 持有并发槽位，需要等待依赖节点 B、C 完成时，
// A 必须先释放自己的槽位，否则 B、C 可能因为没有可用槽位
// 而永远无法执行，造成死锁。
// 返回的 reacquire 函数用于等待结束后重新获取槽位。
func (e *DAGEngine) releaseConcurrency() func() {
	if e.concurrencySemaphore == nil {
		return func() {}
	}
	<-e.concurrencySemaphore
	return func() {
		e.concurrencySemaphore <- struct{}{}
	}
}
