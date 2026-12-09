package notifications

import (
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/VINIClUS/limnopulse/internal/metriccatalog"
	"pgregory.net/rapid"
)

var (
	supportedLocales = []Locale{LocalePTBR}
	emailTemplates   = map[NotificationKind]TemplateID{
		NotificationKindOpening:  TemplateAlertOpeningV1,
		NotificationKindRecovery: TemplateAlertRecoveryV1,
	}
	telegramTemplates = map[NotificationKind]TemplateID{
		NotificationKindOpening:  TemplateTelegramAlertOpeningV1,
		NotificationKindRecovery: TemplateTelegramAlertRecoveryV1,
	}
	webURLs = []string{
		"https://app.limnopulse.example",
		"https://app.limnopulse.example/",
		"https://limnopulse.example/console/",
	}
)

func safeRuleNames() *rapid.Generator[string] {
	character := rapid.OneOf(rapid.Rune(), rapid.RuneFrom([]rune(`<>&"' aZ9{}.`))).Filter(func(character rune) bool {
		return utf8.ValidRune(character) && !unicode.IsControl(character)
	})
	return rapid.StringOfN(character, 1, 120, -1)
}

func safeTemplateData() *rapid.Generator[EmailTemplateData] {
	return rapid.Custom(func(t *rapid.T) EmailTemplateData {
		metric := rapid.SampledFrom(metriccatalog.All()).Draw(t, "metric")
		var observed *float64
		if rapid.Bool().Draw(t, "has_observed") {
			value := rapid.Float64().Draw(t, "observed")
			observed = &value
		}
		start := time.Unix(rapid.Int64Range(1_000_000_000, 4_000_000_000).Draw(t, "start"), 0).UTC()
		window := time.Duration(rapid.Int64Range(1, int64(24*time.Hour)).Draw(t, "window_ns"))
		return EmailTemplateData{
			RuleName:         safeRuleNames().Draw(t, "rule_name"),
			Severity:         rapid.SampledFrom([]string{"warning", "critical"}).Draw(t, "severity"),
			TenantID:         rapid.StringMatching(`[A-Za-z0-9][A-Za-z0-9._:-]{0,63}`).Draw(t, "tenant"),
			AssetID:          rapid.StringMatching(`ast_[0-9a-f]{32}`).Draw(t, "asset"),
			ComponentID:      rapid.OneOf(rapid.Just(""), rapid.StringMatching(`cmp_[0-9a-f]{32}`)).Draw(t, "component"),
			MetricKey:        metric.Key,
			MetricLabel:      metric.LabelPTBR,
			Unit:             metric.DisplayUnit,
			Operator:         rapid.SampledFrom([]string{"<", "<=", ">", ">="}).Draw(t, "operator"),
			Threshold:        rapid.Float64().Draw(t, "threshold"),
			ObservedValue:    observed,
			EvaluationWindow: window,
			WindowStart:      start,
			WindowEnd:        start.Add(window),
			EvaluatedAt:      start.Add(window + time.Second),
			EventID:          rapid.StringMatching(`alert_[0-9a-f]{64}`).Draw(t, "event"),
		}
	})
}

func checkEmail(t *rapid.T, renderer *TemplateRenderer, templateID TemplateID, locale Locale, data EmailTemplateData) {
	content, err := renderer.Render(templateID, locale, data)
	if err != nil {
		t.Fatalf("Render(%q, %q) error = %v for %+v", templateID, locale, err, data)
	}
	again, _ := renderer.Render(templateID, locale, data)
	if content.TemplateID() != templateID || content.TemplateVersion() != 1 || content.Locale() != locale ||
		len(content.ContentHash()) != 64 || again.ContentHash() != content.ContentHash() {
		t.Fatalf("rendered provenance %q %d %q %q", content.TemplateID(), content.TemplateVersion(), content.Locale(), content.ContentHash())
	}
	subject := content.Subject()
	if strings.ContainsAny(subject, "\r\n") || utf8.RuneCountInString(subject) > MaxEmailSubjectRunes || !strings.Contains(subject, data.RuleName) {
		t.Fatalf("subject %q", subject)
	}
	if !strings.Contains(content.Text(), "Regra: "+data.RuleName) || !strings.Contains(content.Text(), "ID do evento: "+data.EventID) {
		t.Fatalf("plain text lacks the rule or the event: %q", content.Text())
	}
	if strings.ContainsAny(data.RuleName, `<>&"'`) && strings.Contains(content.HTML(), "<dd>"+data.RuleName+"</dd>") {
		t.Fatalf("HTML carries the rule name unescaped: %q", data.RuleName)
	}
}

func checkTelegram(t *rapid.T, kind NotificationKind, locale Locale, data EmailTemplateData, webURL string) {
	content, err := RenderTelegramAlert(kind, data, webURL)
	if err != nil {
		t.Fatalf("RenderTelegramAlert(%q) error = %v for %+v", kind, err, data)
	}
	if err := content.Validate(); err != nil {
		t.Fatalf("rendered Telegram content is invalid: %v", err)
	}
	link, _ := BuildAlertEventURL(webURL, data.TenantID, data.EventID, false)
	lines := strings.Split(content.BodyText(), "\n")
	if content.TemplateID() != telegramTemplates[kind] || content.Locale() != locale ||
		utf8.RuneCountInString(content.BodyText()) > MaxTelegramBodyRunes || lines[len(lines)-1] != link ||
		!strings.Contains(content.BodyText(), "Evento: "+data.EventID) {
		t.Fatalf("telegram body %q", content.BodyText())
	}
}

func TestEveryTemplateRendersForEverySafeInput(t *testing.T) {
	renderer, err := NewTemplateRenderer()
	if err != nil {
		t.Fatalf("NewTemplateRenderer() error = %v", err)
	}
	rapid.Check(t, func(t *rapid.T) {
		data := safeTemplateData().Draw(t, "data")
		webURL := rapid.SampledFrom(webURLs).Draw(t, "web_url")
		for _, locale := range supportedLocales {
			for _, kind := range NotificationKinds() {
				for _, channel := range Channels() {
					switch channel {
					case ChannelEmail:
						checkEmail(t, renderer, emailTemplates[kind], locale, data)
					case ChannelTelegram:
						checkTelegram(t, kind, locale, data, webURL)
					default:
						t.Fatalf("no template for channel %q", channel)
					}
				}
			}
		}
	})
}

func TestTemplatesRefuseUnsupportedLocalesAndUnknownIDs(t *testing.T) {
	renderer, err := NewTemplateRenderer()
	if err != nil {
		t.Fatalf("NewTemplateRenderer() error = %v", err)
	}
	rapid.Check(t, func(t *rapid.T) {
		data := safeTemplateData().Draw(t, "data")
		locale := Locale(rapid.String().Filter(func(value string) bool { return value != string(LocalePTBR) }).Draw(t, "locale"))
		templateID := TemplateID(rapid.String().Filter(func(value string) bool {
			_, err := TemplateID(value).Version()
			return err != nil
		}).Draw(t, "template"))

		if _, err := renderer.Render(TemplateAlertOpeningV1, locale, data); err == nil {
			t.Fatalf("locale %q rendered", locale)
		}
		if _, err := renderer.Render(templateID, LocalePTBR, data); err == nil {
			t.Fatalf("template %q rendered", templateID)
		}
	})
}
