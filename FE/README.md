# NowCPI — Frontend Dashboard Prototype (Stack KTXH)

Prototype giao diện Web Dashboard cho hệ thống **NowCPI** (Giám sát lạm phát & Dự báo nhanh CPI Việt Nam), tuân thủ chặt chẽ cấu hình kỹ thuật và hệ thống thiết kế của **Dashboard KTXH**.

## 1. Công nghệ sử dụng

- **React 19.2** + **TypeScript 5.9** + **Vite 7.2**
- **Tailwind CSS v4.1** (`@tailwindcss/postcss`, không dùng UI kit ngoài)
- **ECharts (`echarts-for-react` 3.0)** với bảng màu `GOVERNMENT_STYLE_COOL_PALETTE` & `QUALITATIVE_PALETTE` (`src/constants/colors.ts`)
- **Iconify (`@iconify/react` 6.0)**, **React Router 7**, **Zustand 5**, **Sonner 2**, **xlsx 0.18**
- **Font:** `Inter` (100–900), cỡ chữ gốc đáp ứng `14px` (≤1536px: `12px`, ≤430px: `10px`)
- **Khung màu KTXH:** Header/Footer `blue-900` (`#1E3A8A`), thanh chạy chữ `orange-200` (`#FED7AA`), nền gradient 135° (`#F5F6F9 → #EDEFF4`), card trắng bo góc `12px` viền `#D7E1F1`, menu chọn `blue-50`/`blue-600`/`blue-700`.

## 2. Cấu trúc 6 màn hình

| Route | Màn hình | Nguồn dữ liệu (Gold-aligned) |
|---|---|---|
| `/` | **Tổng quan Lạm phát (Headline CPI)** | `monthlyOverview.json` + `nowcastBundle.json` |
| `/components` | **Nhóm hàng CPI (12 nhóm COICOP & Heatmap)** | `cpiComponents.json` |
| `/market` | **Tín hiệu Thị trường (Brent, USD/VND, Xăng dầu)** | `marketDaily.json` + `monthlyOverview.json` |
| `/iip` | **Sản xuất Công nghiệp (NSO IIP)** | `iipMonthly.json` |
| `/nowcast` | **Dự báo nhanh (Full Multi-source Ridge & Cutoff PIT)** | `nowcastBundle.json` |
| `/governance` | **Đánh giá Mô hình Backtest & Sức khỏe Pipeline** | `nowcastBundle.json` (`midas_backtest_*`, `pipeline_metrics_latest.json`) |

## 3. Cơ chế tự động lấy dữ liệu lớp Gold (Live) & chạy local

- **Khi Docker/Trino đang chạy (`localhost:8080`):** Mỗi lần mở trình duyệt, bấm **F5**, hoặc bấm nút **"Đồng bộ lớp Gold (Trino)"** trên Header, dashboard tự động gọi `GET /api/gold/live` để truy vấn trực tiếp 5 bảng `delta.gold.*` qua Trino + đọc file mới nhất trong `forecasting/outputs/` và `workspace/pipeline-audit/reports/` — **không cần chạy script tay sau mỗi phiên Airflow**.
- **Khi Docker/Trino đang tắt:** Dashboard tự động dùng snapshot dự phòng trong `FE/src/data/` để vẫn xem demo được ngay (và hiện badge cảnh báo Trino đang tắt).

```powershell
cd FE

# 1. Cài đặt dependencies (chỉ cần chạy lần đầu)
npm install --legacy-peer-deps

# 2. Chạy Dashboard (tự động truy vấn live Trino delta.gold.* mỗi lần mở/F5)
npm run dev

# 3. (Tùy chọn) Lưu cứng snapshot từ Trino Gold ra FE/src/data/*.json để demo offline
npm run data:sync-gold

# 4. Build bản production
npm run build
```
