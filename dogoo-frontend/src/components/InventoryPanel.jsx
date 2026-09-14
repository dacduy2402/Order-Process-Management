import { useState } from 'react';
import { Button, Card, Descriptions, Form, Input, InputNumber, Space, message } from 'antd';
import { DatabaseOutlined, SearchOutlined } from '@ant-design/icons';
import { getStock, seedStock } from '../api/inventoryApi';
import JsonViewer from './JsonViewer';

export default function InventoryPanel() {
  const [seedForm] = Form.useForm();
  const [checkForm] = Form.useForm();
  const [stock, setStock] = useState(null);
  const [lastResponse, setLastResponse] = useState(null);
  const [loading, setLoading] = useState(false);

  async function submitSeed(values) {
    setLoading(true);
    const body = await seedStock(values);
    setLoading(false);
    setLastResponse(body);
    if (body?.success) {
      setStock(body.data);
      message.success('Stock updated');
    } else {
      message.error(body?.message || 'Seed stock failed');
    }
  }

  async function submitCheck(values) {
    setLoading(true);
    const body = await getStock(values.sku);
    setLoading(false);
    setLastResponse(body);
    if (body?.success) {
      setStock(body.data);
    } else {
      setStock(null);
      message.error(body?.message || 'Stock not found');
    }
  }

  return (
    <Space direction="vertical" size="large" className="full-width">
      <div className="two-col">
        <Card title="Seed / Update Stock" className="panel-card">
          <Form layout="vertical" form={seedForm} onFinish={submitSeed} initialValues={{ sku: 'LAPTOP-001', quantity: 100 }}>
            <Form.Item name="sku" label="SKU" rules={[{ required: true }]}>
              <Input placeholder="LAPTOP-001" />
            </Form.Item>
            <Form.Item name="quantity" label="Quantity" rules={[{ required: true }]}>
              <InputNumber min={0} className="full-width" />
            </Form.Item>
            <Button type="primary" htmlType="submit" loading={loading} icon={<DatabaseOutlined />}>Seed Stock</Button>
          </Form>
        </Card>

        <Card title="Check Stock" className="panel-card">
          <Form layout="vertical" form={checkForm} onFinish={submitCheck} initialValues={{ sku: 'LAPTOP-001' }}>
            <Form.Item name="sku" label="SKU" rules={[{ required: true }]}>
              <Input placeholder="LAPTOP-001" />
            </Form.Item>
            <Button type="primary" htmlType="submit" loading={loading} icon={<SearchOutlined />}>Check Stock</Button>
          </Form>
        </Card>
      </div>

      {stock && (
        <Card title="Current Stock">
          <Descriptions bordered size="small" column={1}>
            <Descriptions.Item label="ID">{stock.id}</Descriptions.Item>
            <Descriptions.Item label="SKU">{stock.sku}</Descriptions.Item>
            <Descriptions.Item label="Quantity">{stock.quantity}</Descriptions.Item>
            <Descriptions.Item label="Version">{stock.version}</Descriptions.Item>
          </Descriptions>
        </Card>
      )}

      <Card title="Last Inventory Response">
        <JsonViewer value={lastResponse} />
      </Card>
    </Space>
  );
}
