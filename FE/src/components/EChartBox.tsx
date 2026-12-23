import ReactECharts from 'echarts-for-react'
import type { EChartsOption } from 'echarts'

interface EChartBoxProps {
  option: EChartsOption
  height?: number | string
  className?: string
}

export function EChartBox({ option, height = 300, className = '' }: EChartBoxProps) {
  const mergedOption: EChartsOption = {
    textStyle: {
      fontFamily: 'Inter, sans-serif',
      color: '#374151',
    },
    ...option,
  }

  return (
    <ReactECharts
      option={mergedOption}
      notMerge
      lazyUpdate
      style={{ height: typeof height === 'number' ? `${height}px` : height, width: '100%' }}
      className={className}
    />
  )
}
