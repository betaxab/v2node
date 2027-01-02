package task

import (
	"context"
	"errors"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type Task struct {
	Name      string
	Interval  time.Duration
	Execute   func(context.Context) error
	Access    sync.RWMutex
	Running   bool
	ReloadCh  chan struct{}
	Stop      chan struct{}
	StopGrace time.Duration
	done      chan struct{}
}

func (t *Task) Start(first bool) error {
	t.Access.Lock()
	if t.Running {
		t.Access.Unlock()
		return nil
	}
	t.Running = true
	stop, done := make(chan struct{}), make(chan struct{})
	t.Stop, t.done = stop, done
	t.Access.Unlock()
	go func() {
		defer close(done)
		timer := time.NewTimer(t.Interval)
		defer timer.Stop()
		if first {
			if err := t.executeWithTimeout(stop); err != nil {
				return
			}
		}

		for {
			timer.Reset(t.Interval)
			select {
			case <-timer.C:
				// continue
			case <-stop:
				return
			}

			if err := t.executeWithTimeout(stop); err != nil {
				log.Errorf("Task %s execution error: %v", t.Name, err)
				return
			}
		}
	}()

	return nil
}

func (t *Task) ExecuteWithTimeout() error {
	return t.executeWithTimeout(nil)
}

func (t *Task) executeWithTimeout(stop <-chan struct{}) error {
	select {
	case <-stop:
		return nil
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), min(5*t.Interval, 5*time.Minute))
	defer cancel()
	done := make(chan error, 1)

	go func() {
		done <- t.Execute(ctx)
	}()

	select {
	case <-stop:
		// 给已经发出的流量请求留出确认时间。主动关闭不触发重载。
		if t.StopGrace > 0 {
			select {
			case <-done:
				return nil
			case <-time.After(t.StopGrace):
			case <-ctx.Done():
			}
		}
		cancel()
		<-done
		return nil
	case <-ctx.Done():
		log.Errorf("Task %s execution timed out, reloading", t.Name)
		if t.ReloadCh != nil {
			select {
			case t.ReloadCh <- struct{}{}:
			default:
			}
		} else {
			log.Panic("Reload failed")
		}
		// 定时任务结束后才能释放旧内核。独立调用仍按超时返回。
		if stop != nil {
			<-done
		}
		return nil
	case err := <-done:
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil
		}
		return err
	}
}

func (t *Task) safeStop() {
	t.Access.Lock()
	if t.Running {
		t.Running = false
		close(t.Stop)
	}
	t.Access.Unlock()
}

func (t *Task) Close() {
	t.safeStop()
	log.Warningf("Task %s stopped", t.Name)
}

// Wait 在 Close 后调用，仅用于会响应上下文取消的任务。
func (t *Task) Wait() {
	t.Access.RLock()
	done := t.done
	t.Access.RUnlock()
	if done != nil {
		<-done
	}
}
