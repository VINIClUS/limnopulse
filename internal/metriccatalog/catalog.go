package metriccatalog

const Version = "metric-catalog@1"

type Metric struct {
	Key         string
	LabelPTBR   string
	DisplayUnit string
}

var metrics = [...]Metric{
	{Key: "water.temperature", LabelPTBR: "Temperatura da água", DisplayUnit: "°C"},
	{Key: "water.ph", LabelPTBR: "pH", DisplayUnit: "pH"},
	{Key: "water.dissolved_oxygen", LabelPTBR: "Oxigênio dissolvido", DisplayUnit: "mg/L"},
	{Key: "water.turbidity", LabelPTBR: "Turbidez", DisplayUnit: "NTU"},
	{Key: "water.salinity", LabelPTBR: "Salinidade", DisplayUnit: "ppt"},
	{Key: "device.battery_voltage", LabelPTBR: "Tensão da bateria", DisplayUnit: "V"},
	{Key: "device.rssi", LabelPTBR: "Intensidade do sinal (RSSI)", DisplayUnit: "dBm"},
}

func All() []Metric {
	return append([]Metric(nil), metrics[:]...)
}

func Lookup(key string) (Metric, bool) {
	for _, metric := range metrics {
		if metric.Key == key {
			return metric, true
		}
	}
	return Metric{}, false
}
