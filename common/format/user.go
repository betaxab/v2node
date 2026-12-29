package format

import (
	"fmt"
	"strings"
)

func UserTag(tag string, uuid string) string {
	return fmt.Sprintf("%s|%s", tag, uuid)
}

// 注册代次只在节点进程内使用，区分同一用户删除前后的连接。
func RegistrationEmail(userTag string, generation uint64) string {
	return fmt.Sprintf("%s|reg:%d", userTag, generation)
}

// 只移除最后一个代次后缀，节点标签本身可能包含分隔符。
func UserTagFromEmail(email string) string {
	if i := strings.LastIndex(email, "|reg:"); i >= 0 {
		return email[:i]
	}
	return email
}
