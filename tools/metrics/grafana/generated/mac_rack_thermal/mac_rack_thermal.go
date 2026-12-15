// Generates a Grafana dashboard for comparing Mac temperatures by physical location.
package main

import (
	"fmt"

	"github.com/buildbuddy-io/buildbuddy/tools/metrics/grafana/generated/dash"
	"github.com/grafana/grafana-foundation-sdk/go/dashboard"
	"github.com/grafana/grafana-foundation-sdk/go/timeseries"
)

const (
	thermalMetric = `node_thermal_temperature_celsius{job="mac-rack-thermal"`
	regionFilter  = `,region=~"${region}"`
	rackFilter    = `,rack=~"${rack}"`
	rackUFilter   = `,rack_u=~"${rack_u}"`
)

func locationVariable(name, label, filters string) *dashboard.QueryVariableBuilder {
	query := fmt.Sprintf("label_values(%s%s},%s)", thermalMetric, filters, name)
	return dash.QueryVar(name, query).
		Label(label).
		Multi(true).
		IncludeAll(true).
		AllValue(".+").
		Current(dash.SelectedOption("All", "$__all")).
		Refresh(dashboard.VariableRefreshOnTimeRangeChanged)
}

func temperaturePanel(id uint32, title, group, legend string, position dashboard.GridPos) *timeseries.PanelBuilder {
	query := fmt.Sprintf(`quantile by (%s) (
  0.5,
  max by (region, rack, rack_u, inventory_hostname) (
    avg_over_time(%s%s%s%s}[5m])
  )
)`, group, thermalMetric, regionFilter, rackFilter, rackUFilter)
	return dash.Timeseries(title, "celsius").
		Id(id).
		Description("Median across selected Macs. Each Mac contributes its hottest PMU die sensor after averaging each sensor over five minutes. Shelf height is the sled's starting U, counted from the bottom.").
		GridPos(position).
		WithTarget(dash.PromQuery(query, legend).RefId("A"))
}

func main() {
	dash.MustMarshal(dashboard.NewDashboardBuilder("Mac Rack Temperatures").
		Uid("mac-rack-thermal").
		Tags([]string{"generated", "file:mac-rack-thermal.json"}).
		Time("now-3h", "now").
		Refresh("1m").
		WithVariable(locationVariable("region", "Datacenter", "")).
		WithVariable(locationVariable("rack", "Rack", regionFilter)).
		WithVariable(locationVariable("rack_u", "Shelf starting U", regionFilter+rackFilter).
			Sort(dashboard.VariableSortNumericalAsc)).
		WithPanel(temperaturePanel(1, "Median die temperature by datacenter", "region", "{{region}}",
			dashboard.GridPos{X: 0, Y: 0, W: 12, H: 8})).
		WithPanel(temperaturePanel(2, "Median die temperature by rack", "region, rack", "{{region}} / Rack {{rack}}",
			dashboard.GridPos{X: 12, Y: 0, W: 12, H: 8})).
		WithPanel(temperaturePanel(3, "Median die temperature by shelf", "region, rack, rack_u", "{{region}} / Rack {{rack}} / U{{rack_u}}",
			dashboard.GridPos{X: 0, Y: 8, W: 24, H: 10})).
		Build())
}
