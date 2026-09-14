import { Tag } from 'antd';

const COLOR_BY_STATUS = {
  PENDING: 'default',
  PROCESSING: 'processing',
  COMPLETED: 'success',
  FAILED: 'error',
  CANCELLED: 'error'
};

export const TERMINAL_STATUSES = new Set(['COMPLETED', 'FAILED', 'CANCELLED']);

export default function StatusTag({ status }) {
  if (!status) return <Tag>UNKNOWN</Tag>;
  return <Tag color={COLOR_BY_STATUS[status] || 'default'}>{status}</Tag>;
}
