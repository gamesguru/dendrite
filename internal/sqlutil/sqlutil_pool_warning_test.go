package sqlutil_test

import (
	"strings"
	"testing"

	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"codefloe.com/pat-s/zendrite/internal/sqlutil"
	"codefloe.com/pat-s/zendrite/setup/config"
	"codefloe.com/pat-s/zendrite/test"
)

// A negative max_open_conns means unlimited to database/sql, so it must not be
// reported as a small pool.
func TestOpenNegativeMaxOpenConnsWarnsUnlimited(t *testing.T) {
	connStr, closeDB := test.PrepareDBConnectionString(t, test.DBTypePostgres)
	defer closeDB()
	hook := logtest.NewGlobal()
	defer hook.Reset()

	db, err := sqlutil.Open(&config.DatabaseOptions{
		ConnectionString:   config.DataSource(connStr),
		MaxOpenConnections: -1,
	}, sqlutil.NewExclusiveWriter())
	require.NoError(t, err)
	require.NoError(t, db.Close())

	var messages []string
	for _, entry := range hook.AllEntries() {
		messages = append(messages, entry.Message)
	}
	all := strings.Join(messages, "\n")
	require.Contains(t, all, "to be unlimited")
	require.NotContains(t, all, "max_open_conns is only")
}
