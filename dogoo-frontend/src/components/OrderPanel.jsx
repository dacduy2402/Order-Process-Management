import { useState } from 'react';
import { Button, Card, Descriptions, Form, Input, InputNumber, Space, Table, message } from 'antd';
import { MinusCircleOutlined, PlusOutlined, SearchOutlined, ShoppingCartOutlined } from '@ant-design/icons';
import { createOrder, getOrder } from '../api/orderApi';
import JsonViewer from './JsonViewer';
import StatusTag from './StatusTag';

export default function OrderPanel({ onWatchOrder }) {
  const [createForm] = Form.useForm();
  const [getForm] = Form.useForm();
  const [order, setOrder] = useState(null);
  const [lastResponse, setLastResponse] = useState(null);
  const [loading, setLoading] = useState(false);

  async function submitCreate(values) {
    const payload = {
      customerId: values.customerId,
      items: (values.items || []).filter(item => item?.sku)
    };

    if (!payload.items.length) {
      message.error('Add at least one item');
      return;
    }

    setLoading(true);
    const body = await createOrder(payload);
    setLoading(false);
    setLastResponse(body);

    if (body?.success) {
      setOrder(body.data);
      onWatchOrder?.(body.data.id);
      message.success(`Order #${body.data.id} created. Saga is running.`);
    } else {
      message.error(body?.message || 'Create order failed');
    }
  }

  async function submitGet(values) {
    setLoading(true);
    const body = await getOrder(values.orderId);
    setLoading(false);
    setLastResponse(body);

    if (body?.success) {
      setOrder(body.data);
      onWatchOrder?.(body.data.id);
    } else {
      message.error(body?.message || 'Load order failed');
    }
  }

  const itemColumns = [
    { title: 'ID', dataIndex: 'id' },
    { title: 'Product ID', dataIndex: 'productId' },
    { title: 'SKU', dataIndex: 'sku' },
    { title: 'Quantity', dataIndex: 'quantity' },
    { title: 'Unit Price', dataIndex: 'unitPrice' }
  ];

  return (
    <Space direction="vertical" size="large" className="full-width">
      <Card title="Create Order">
        <Form
          layout="vertical"
          form={createForm}
          onFinish={submitCreate}
          initialValues={{
            customerId: 1,
            items: [{ productId: 1, sku: 'LAPTOP-001', quantity: 1 }]
          }}
        >
          <Form.Item name="customerId" label="Customer ID" rules={[{ required: true }]}>
            <InputNumber min={1} className="full-width" />
          </Form.Item>

          <Form.List name="items">
            {(fields, { add, remove }) => (
              <Space direction="vertical" className="full-width">
                {fields.map(({ key, name, ...restField }) => (
                  <div className="order-item-row" key={key}>
                    <Form.Item {...restField} name={[name, 'productId']} label="Product ID" rules={[{ required: true }]}>
                      <InputNumber min={1} className="full-width" />
                    </Form.Item>
                    <Form.Item {...restField} name={[name, 'sku']} label="SKU" rules={[{ required: true }]}>
                      <Input placeholder="LAPTOP-001" />
                    </Form.Item>
                    <Form.Item {...restField} name={[name, 'quantity']} label="Quantity" rules={[{ required: true }]}>
                      <InputNumber min={1} className="full-width" />
                    </Form.Item>
                    <Button danger icon={<MinusCircleOutlined />} onClick={() => remove(name)}>Remove</Button>
                  </div>
                ))}
                <Button icon={<PlusOutlined />} onClick={() => add({ productId: 1, sku: '', quantity: 1 })}>Add Item</Button>
              </Space>
            )}
          </Form.List>

          <Button className="top-gap" type="primary" htmlType="submit" loading={loading} icon={<ShoppingCartOutlined />}>Create Order</Button>
        </Form>
      </Card>

      <Card title="Get Order">
        <Form layout="inline" form={getForm} onFinish={submitGet}>
          <Form.Item name="orderId" rules={[{ required: true }]}>
            <InputNumber min={1} placeholder="Order ID" />
          </Form.Item>
          <Button type="primary" htmlType="submit" loading={loading} icon={<SearchOutlined />}>Get Order</Button>
        </Form>
      </Card>

      {order && (
        <Card title={`Order #${order.id}`}>
          <Descriptions bordered size="small" column={2}>
            <Descriptions.Item label="Status"><StatusTag status={order.status} /></Descriptions.Item>
            <Descriptions.Item label="Customer">{order.customerId}</Descriptions.Item>
            <Descriptions.Item label="Total">{order.totalAmount}</Descriptions.Item>
            <Descriptions.Item label="Inventory Deducted">{order.inventoryDeducted ? '✅' : '⏳'}</Descriptions.Item>
            <Descriptions.Item label="Invoice Generated">{order.invoiceGenerated ? '✅' : '⏳'}</Descriptions.Item>
          </Descriptions>
          <Table className="top-gap" rowKey="id" columns={itemColumns} dataSource={order.items || []} pagination={false} scroll={{ x: true }} />
        </Card>
      )}

      <Card title="Last Order Response">
        <JsonViewer value={lastResponse} />
      </Card>
    </Space>
  );
}
