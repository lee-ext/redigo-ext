package redix

// CmdPublish prepares PUBLISH.
type CmdPublish struct {
	conn    CmdConn
	channel string
	message any
}

func (q CmdConn) Publish(channel string, message any) CmdPublish {
	return CmdPublish{conn: q, channel: channel, message: message}
}

func (c CmdPublish) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("PUBLISH", []any{c.channel, c.message}...)}
}

// CmdSPublish prepares SPUBLISH.
type CmdSPublish struct {
	conn    CmdConn
	channel string
	message any
}

func (q CmdConn) SPublish(channel string, message any) CmdSPublish {
	return CmdSPublish{conn: q, channel: channel, message: message}
}

func (c CmdSPublish) Exec() OneRes {
	return OneRes{base: c.conn.Cmd("SPUBLISH", []any{c.channel, c.message}...)}
}
