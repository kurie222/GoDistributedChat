package writer

import (
	"reflect"
	"testing"

	"github.com/kurie222/GoDistributedChat/internal/infra/rabbitmq"
)

func TestConversationID(t *testing.T) {
	to := 9
	group := 11
	tests := []struct {
		name string
		in   rabbitmq.PersistEvent
		want string
	}{
		{
			name: "single message ordered",
			in: rabbitmq.PersistEvent{
				FromUserID: 10,
				ToUserID:   &to,
			},
			want: "single:9:10",
		},
		{
			name: "group message",
			in: rabbitmq.PersistEvent{
				FromUserID: 10,
				GroupID:    &group,
			},
			want: "group:11",
		},
	}
	for _, tt := range tests {
		if got := conversationID(tt.in); got != tt.want {
			t.Fatalf("%s got=%s want=%s", tt.name, got, tt.want)
		}
	}
}

func TestUniqueInts(t *testing.T) {
	in := []int{1, 2, 1, 3, 2}
	want := []int{1, 2, 3}
	got := uniqueInts(in)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("uniqueInts got=%v want=%v", got, want)
	}
}
