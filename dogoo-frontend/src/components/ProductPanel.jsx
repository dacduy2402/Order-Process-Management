import { useState } from 'react';
import { Button, Card, Form, Input, InputNumber, Space, Table, message } from 'antd';
import { PlusOutlined, ReloadOutlined } from '@ant-design/icons';
import { createProduct, listProducts } from '../api/productApi';
import JsonViewer from './JsonViewer';

export default function ProductPanel() {
  const [form] = Form.useForm();
  const [products, setProducts] = useState([]);
  const [lastResponse, setLastResponse] = useState(null);
  const [loading, setLoading] = useState(false);

  async function submit(values) {
    setLoading(true);
    const body = await createProduct(values);
    setLoading(false);
    setLastResponse(body);
    if (body?.success) {
      message.success('Product created');
      form.resetFields();
      await refreshProducts();
    } else {
      message.error(body?.message || 'Create product failed');
    }
  }

  async function refreshProducts() {
    setLoading(true);
    const body = await listProducts();
    setLoading(false);
    setLastResponse(body);
    if (body?.success) {
      setProducts(body.data || []);
    } else {
      message.error(body?.message || 'Load products failed');
    }
  }

  const columns = [
    { title: 'ID', dataIndex: 'id', width: 80 },
    { title: 'SKU', dataIndex: 'sku' },
    { title: 'Name', dataIndex: 'name' },
    { title: 'Category', dataIndex: 'category' },
    { title: 'Price', dataIndex: 'price' },
    { title: 'Active', dataIndex: 'active', render: value => value ? '✅' : '❌' }
  ];

  return (
    <Space direction="vertical" size="large" className="full-width">
      <Card title="Create Product">
        <Form layout="vertical" form={form} onFinish={submit} initialValues={{ sku: 'LAPTOP-001', category: 'Electronics', price: 2500 }}>
          <div className="form-grid">
            <Form.Item name="sku" label="SKU" rules={[{ required: true }]}>
              <Input placeholder="LAPTOP-001" />
            </Form.Item>
            <Form.Item name="name" label="Name" rules={[{ required: true }]}>
              <Input placeholder="MacBook Pro M3" />
            </Form.Item>
            <Form.Item name="category" label="Category">
              <Input placeholder="Electronics" />
            </Form.Item>
            <Form.Item name="price" label="Price" rules={[{ required: true }]}>
              <InputNumber min={0} precision={2} className="full-width" />
            </Form.Item>
          </div>
          <Button type="primary" htmlType="submit" loading={loading} icon={<PlusOutlined />}>Create Product</Button>
        </Form>
      </Card>

      <Card title="Products" extra={<Button icon={<ReloadOutlined />} onClick={refreshProducts} loading={loading}>Refresh</Button>}>
        <Table rowKey="id" columns={columns} dataSource={products} pagination={{ pageSize: 5 }} scroll={{ x: true }} />
      </Card>

      <Card title="Last Product Response">
        <JsonViewer value={lastResponse} />
      </Card>
    </Space>
  );
}
