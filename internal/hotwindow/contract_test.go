package hotwindow_test

import (
	"testing"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/storagetest"
)

func TestMemoryStorageContract(t *testing.T) {
	storagetest.Run(t, func(_ *testing.T, o storagetest.Options) func() hotwindow.Storage {
		opts := []hotwindow.Option{hotwindow.WithRetention(o.Retention)}
		if o.Clock != nil {
			opts = append(opts, hotwindow.WithClock(o.Clock))
		}
		if o.Epochs != nil {
			opts = append(opts, hotwindow.WithEpochSource(o.Epochs))
		}
		s := hotwindow.NewMemoryStorage(opts...)
		return func() hotwindow.Storage { return s }
	})
}
