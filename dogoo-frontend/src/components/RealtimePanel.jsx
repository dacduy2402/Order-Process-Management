import { useEffect, useRef, useState } from 'react';
import { Alert, Button, Card, Form, InputNumber, List, Space, Typography, message } from 'antd';
import { DisconnectOutlined, PlayCircleOutlined, SyncOutlined } from '@ant-design/icons';
import { getOrder } from '../api/orderApi';
import StatusTag, { TERMINAL_STATUSES } from './StatusTag';

export default function RealtimePanel({ watchOrderId, onWatchOrderChange }) {
  const [form] = Form.useForm();
  const [connected, setConnected] = useState(false);
  const [polling, setPolling] = useState(false);
  const [currentStatus, setCurrentStatus] = useState(null);
  const [logs, setLogs] = useState([]);
  const wsRef = useRef(null);
  const pollRef = useRef(null);

  useEffect(() => {
    if (watchOrderId) {
      form.setFieldsValue({ orderId: watchOrderId });
    }
  }, [watchOrderId, form]);

  useEffect(() => () => {
    disconnectWebSocket();
    stopPolling();
  }, []);

  function addLog(text, status = 'INFO') {
    setLogs(prev => [{ time: new Date().toLocaleTimeString(), text, status }, ...prev].slice(0, 50));
  }

  function getOrderId() {
    const orderId = form.getFieldValue('orderId');
    if (!orderId) {
      message.error('Enter an Order ID');
      return null;
    }
    onWatchOrderChange?.(orderId);
    return orderId;
  }

  function connectWebSocket() {
    const orderId = getOrderId();
    if (!orderId) return;

    disconnectWebSocket();
    const url = `ws://localhost:8083/ws/orders/${orderId}`;
    const ws = new WebSocket(url);
    wsRef.current = ws;
    addLog(`Connecting to ${url}`);

    ws.onopen = () => {
      setConnected(true);
      addLog(`Connected to order #${orderId}`);
    };

    ws.onmessage = event => {
      let payload;
      try {
        payload = JSON.parse(event.data);
      } catch {
        payload = { status: event.data };
      }

      setCurrentStatus(payload.status);
      addLog(`WebSocket status update: ${payload.status}`, payload.status);

      if (TERMINAL_STATUSES.has(payload.status)) {
        addLog(`Terminal status reached: ${payload.status}. Closing WebSocket.`, payload.status);
        ws.close();
      }
    };

    ws.onerror = () => addLog('WebSocket error', 'FAILED');

    ws.onclose = event => {
      setConnected(false);
      wsRef.current = null;
      addLog(`WebSocket closed, code=${event.code}`);
    };
  }

  function disconnectWebSocket() {
    if (wsRef.current) {
      wsRef.current.close();
      wsRef.current = null;
    }
    setConnected(false);
  }

  function startPolling() {
    const orderId = getOrderId();
    if (!orderId) return;

    stopPolling();
    setPolling(true);
    addLog(`Polling started for order #${orderId}`);

    pollRef.current = setInterval(async () => {
      const body = await getOrder(orderId);
      if (body?.success) {
        const order = body.data;
        setCurrentStatus(order.status);
        addLog(`Poll status=${order.status}, inventory=${order.inventoryDeducted}, invoice=${order.invoiceGenerated}`, order.status);
        if (TERMINAL_STATUSES.has(order.status)) {
          stopPolling();
          addLog(`Terminal status reached: ${order.status}. Polling stopped.`, order.status);
        }
      } else {
        addLog(body?.message || 'Polling failed', 'FAILED');
      }
    }, 2000);
  }

  function stopPolling() {
    if (pollRef.current) {
      clearInterval(pollRef.current);
      pollRef.current = null;
      addLog('Polling stopped');
    }
    setPolling(false);
  }

  return (
    <Space direction="vertical" size="large" className="full-width">
      <Alert
        type={connected || polling ? 'info' : 'warning'}
        showIcon
        message="Realtime order status"
        description="WebSocket connects directly to Order Service on port 8083. Polling uses API Gateway as fallback."
      />

      <Card title="Watch Order">
        <Form layout="inline" form={form} initialValues={{ orderId: watchOrderId }}>
          <Form.Item name="orderId" rules={[{ required: true }]}>
            <InputNumber min={1} placeholder="Order ID" />
          </Form.Item>
          <Button type="primary" icon={<PlayCircleOutlined />} onClick={connectWebSocket} disabled={connected}>Connect WebSocket</Button>
          <Button icon={<DisconnectOutlined />} onClick={disconnectWebSocket} disabled={!connected}>Disconnect</Button>
          <Button icon={<SyncOutlined />} onClick={startPolling} disabled={polling}>Start Polling</Button>
          <Button onClick={stopPolling} disabled={!polling}>Stop Polling</Button>
        </Form>

        <div className="top-gap">
          <Typography.Text strong>Current status: </Typography.Text>
          <StatusTag status={currentStatus} />
        </div>
      </Card>

      <Card title="Realtime Log">
        <List
          size="small"
          bordered
          dataSource={logs}
          locale={{ emptyText: 'No events yet' }}
          renderItem={item => (
            <List.Item>
              <Space>
                <Typography.Text type="secondary">[{item.time}]</Typography.Text>
                <StatusTag status={item.status} />
                <Typography.Text>{item.text}</Typography.Text>
              </Space>
            </List.Item>
          )}
        />
      </Card>
    </Space>
  );
}
