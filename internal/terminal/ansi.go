package terminal

const (
	Reset      = "\x1b[0m"
	Bold       = "\x1b[1m"
	Gray       = "\x1b[90m"
	Red        = "\x1b[31m"
	Green      = "\x1b[32m"
	Yellow     = "\x1b[33m"
	Cyan       = "\x1b[36m"
	Purple     = "\x1b[38;5;147m"
	RedBold    = Bold + Red
	GreenBold  = Bold + Green
	YellowBold = Bold + Yellow
	PurpleBold = Bold + Purple
)

// Paint applies an ANSI style and always resets it before returning.
func Paint(style, text string) string {
	return style + text + Reset
}
