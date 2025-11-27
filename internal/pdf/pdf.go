package pdf

import (
	"os/exec"

	"github.com/jung-kurt/gofpdf"
)

func run(cmd string, args ...string) error {
	c := exec.Command(cmd, args...)
	_, err := c.CombinedOutput()

	return err
}

func AddButton(source string) error {
	p := gofpdf.New("P", "pt", "A4", "")
	p.AddPage()

	pageW, _ := p.GetPageSize()

	w := 120.0
	h := 35.0
	radius := 10.0
	margin := 20.0

	x := pageW - w - (margin / 2)
	y := margin

	// --- Shadow layer (darker green) ---
	p.SetAlpha(0.30, "Normal")
	p.SetFillColor(90, 240, 140) // dark green shadow
	p.RoundedRect(x, y+6, w, h, radius, "1234", "F")

	// --- Main button layer (light green) ---
	p.SetAlpha(1, "Normal")     // back to solid
	p.SetFillColor(60, 203, 97) // main green
	p.RoundedRect(x, y, w, h, radius, "1234", "F")

	p.SetTextColor(255, 255, 255)
	p.SetFont("Arial", "B", 14)

	textHeight := 18.0
	centeredY := y + (h-textHeight)/2

	p.SetXY(x, centeredY)
	p.CellFormat(w, textHeight, "Play Intro", "", 0, "C", false, 0, "")

	// ADD CLICKABLE LINK HERE (this makes the area clickable)
	p.LinkString(x, y, w, h, "https://github.com")

	// Save PDF
	p.OutputFileAndClose("overlay.pdf")

	return run(
		"qpdf",
		"--replace-input",
		source,
		"--overlay",
		"overlay.pdf",
		"--repeat=1",
		"--",
	)
}
