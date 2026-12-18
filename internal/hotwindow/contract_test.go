package hotwindow_test

import (
	"testing"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/storagetest"
)

func TestMemoryStorageContract(t *testing.T) {
	storagetest.Run(t, func(o storagetest.Options) hotwindow.Storage {
		opts := []hotwindow.Option{hotwindow.WithRetention(o.Retention)}
		if o.Clock != nil {
			opts = append(opts, hotwindow.WithClock(o.Clock))
		}
		if o.Epochs != nil {
			opts = append(opts, hotwindow.WithEpochSource(o.Epochs))
		}
		return hotwindow.NewMemoryStorage(opts...)
	})
}
