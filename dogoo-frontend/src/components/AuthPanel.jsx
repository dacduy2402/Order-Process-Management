import { useState } from 'react';
import { Alert, Button, Card, Form, Input, Space, Typography, message } from 'antd';
import { LoginOutlined, LogoutOutlined, UserAddOutlined } from '@ant-design/icons';
import { login, register } from '../api/authApi';
import { clearSession, setSession } from '../api/client';
import JsonViewer from './JsonViewer';

export default function AuthPanel({ user, onAuthChange }) {
  const [registerForm] = Form.useForm();
  const [loginForm] = Form.useForm();
  const [lastResponse, setLastResponse] = useState(null);

  async function submitRegister(values) {
    const body = await register(values);
    setLastResponse(body);
    if (body?.success) {
      setSession(body.data);
      onAuthChange(body.data);
      message.success('Registered and logged in');
      registerForm.resetFields();
    } else {
      message.error(body?.message || 'Register failed');
    }
  }

  async function submitLogin(values) {
    const body = await login(values);
    setLastResponse(body);
    if (body?.success) {
      setSession(body.data);
      onAuthChange(body.data);
      message.success('Logged in');
      loginForm.resetFields();
    } else {
      message.error(body?.message || 'Login failed');
    }
  }

  function logout() {
    clearSession();
    onAuthChange(null);
    message.info('Logged out');
  }

  return (
    <Space direction="vertical" size="large" className="full-width">
      {user ? (
        <Alert
          type="success"
          showIcon
          message={`Logged in as ${user.username}`}
          description={`userId=${user.userId}, role=${user.role}`}
          action={<Button icon={<LogoutOutlined />} onClick={logout}>Logout</Button>}
        />
      ) : (
        <Alert type="warning" showIcon message="Not logged in" description="Register or login before using Product, Inventory, and Order APIs." />
      )}

      <div className="two-col">
        <Card title="Register" className="panel-card">
          <Form layout="vertical" form={registerForm} onFinish={submitRegister}>
            <Form.Item name="username" label="Username" rules={[{ required: true }]}>
              <Input placeholder="duy" />
            </Form.Item>
            <Form.Item name="password" label="Password" rules={[{ required: true }]}>
              <Input.Password placeholder="123456" />
            </Form.Item>
            <Button type="primary" htmlType="submit" icon={<UserAddOutlined />}>Register</Button>
          </Form>
        </Card>

        <Card title="Login" className="panel-card">
          <Form layout="vertical" form={loginForm} onFinish={submitLogin}>
            <Form.Item name="username" label="Username" rules={[{ required: true }]}>
              <Input placeholder="duy" />
            </Form.Item>
            <Form.Item name="password" label="Password" rules={[{ required: true }]}>
              <Input.Password placeholder="123456" />
            </Form.Item>
            <Button type="primary" htmlType="submit" icon={<LoginOutlined />}>Login</Button>
          </Form>
        </Card>
      </div>

      <Card title="Last Auth Response">
        <Typography.Text type="secondary">Backend response wrapper.</Typography.Text>
        <JsonViewer value={lastResponse} />
      </Card>
    </Space>
  );
}
