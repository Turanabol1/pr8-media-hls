// Package model містить спільні структури даних конвеєра.
package model

import "time"

// VideoTask — завдання на підготовку медіапотоку.
type VideoTask struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}

// SupportedResolutions — перелік роздільних здатностей, які підтримує воркер.
var SupportedResolutions = map[string]bool{
	"1080p": true,
	"720p":  true,
	"480p":  true,
}

// IsSupportedResolution перевіряє, чи можна обробити цільову роздільну здатність.
func IsSupportedResolution(res string) bool {
	return SupportedResolutions[res]
}
