import * as XLSX from 'xlsx'
import { toast } from 'sonner'

export function exportRowsToExcel<T extends Record<string, unknown>>(
  rows: T[],
  fileName: string,
  sheetName = 'NowCPI_Data',
): void {
  if (!rows.length) {
    toast.warning('Không có dữ liệu để xuất Excel')
    return
  }
  const worksheet = XLSX.utils.json_to_sheet(rows)
  const workbook = XLSX.utils.book_new()
  XLSX.utils.book_append_sheet(workbook, worksheet, sheetName)
  XLSX.writeFile(workbook, `${fileName}.xlsx`)
  toast.success(`Đã xuất file ${fileName}.xlsx (${rows.length} dòng)`)
}
