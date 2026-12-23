import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom'
import { Toaster } from 'sonner'
import { Layout } from './components/Layout'
import { InflationOverviewPage } from './pages/InflationOverviewPage'
import { CpiComponentsPage } from './pages/CpiComponentsPage'
import { MarketInputsPage } from './pages/MarketInputsPage'
import { IndustrialProductionPage } from './pages/IndustrialProductionPage'
import { NowcastContextPage } from './pages/NowcastContextPage'
import { GovernancePage } from './pages/GovernancePage'

export function App() {
  return (
    <BrowserRouter>
      <Toaster position="top-right" richColors />
      <Routes>
        <Route path="/" element={<Layout />}>
          <Route index element={<InflationOverviewPage />} />
          <Route path="components" element={<CpiComponentsPage />} />
          <Route path="market" element={<MarketInputsPage />} />
          <Route path="iip" element={<IndustrialProductionPage />} />
          <Route path="nowcast" element={<NowcastContextPage />} />
          <Route path="governance" element={<GovernancePage />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Route>
      </Routes>
    </BrowserRouter>
  )
}

export default App
