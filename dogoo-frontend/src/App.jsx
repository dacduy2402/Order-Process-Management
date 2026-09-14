import { useState } from 'react';
import { ApiOutlined, ClusterOutlined, DatabaseOutlined, HomeOutlined, LinkOutlined, LoginOutlined, ProductOutlined, ShoppingCartOutlined } from '@ant-design/icons';
import { Button, Card, Layout, Space, Tabs, Tag, Typography } from 'antd';
import AuthPanel from './components/AuthPanel';
import InventoryPanel from './components/InventoryPanel';
import OrderPanel from './components/OrderPanel';
import ProductPanel from './components/ProductPanel';
import RealtimePanel from './components/RealtimePanel';
import { clearSession, getUser } from './api/client';

const { Header, Content, Footer } = Layout;
const { Title, Text } = Typography;

export default function App() {
  const [user, setUser] = useState(getUser());
  const [watchOrderId, setWatchOrderId] = useState(null);

  function logout() {
    clearSession();
    setUser(null);
  }

  const tabItems = [
    {
      key: 'auth',
      label: <span><LoginOutlined /> Auth</span>,
      children: <AuthPanel user={user} onAuthChange={setUser} />
    },
    {
      key: 'products',
      label: <span><ProductOutlined /> Products</span>,
      children: <ProductPanel />
    },
    {
      key: 'inventory',
      label: <span><DatabaseOutlined /> Inventory</span>,
      children: <InventoryPanel />
    },
    {
      key: 'orders',
      label: <span><ShoppingCartOutlined /> Orders</span>,
      children: <OrderPanel onWatchOrder={setWatchOrderId} />
    },
    {
      key: 'realtime',
      label: <span><ApiOutlined /> Realtime</span>,
      children: <RealtimePanel watchOrderId={watchOrderId} onWatchOrderChange={setWatchOrderId} />
    },
    {
      key: 'links',
      label: <span><LinkOutlined /> Links</span>,
      children: <QuickLinks />
    }
  ];

  return (
    <Layout className="app-shell">
      <Header className="app-header">
        <Space direction="vertical" size={0}>
          <Title level={3} className="app-title"><ClusterOutlined /> DoGoo Order Management</Title>
          <Text className="app-subtitle">React client for Spring Boot microservices, Kafka Saga, Gateway, Swagger</Text>
        </Space>
        <Space>
          {user ? <Tag color="green">{user.username} · {user.role}</Tag> : <Tag color="orange">Not logged in</Tag>}
          {user && <Button onClick={logout}>Logout</Button>}
        </Space>
      </Header>

      <Content className="app-content">
        <Card className="main-card">
          <Tabs defaultActiveKey="auth" items={tabItems} />
        </Card>
      </Content>

      <Footer className="app-footer">DoGoo Microservices Demo · API Gateway :8080 · React :5173</Footer>
    </Layout>
  );
}

function QuickLinks() {
  const links = [
    { label: 'Swagger UI', url: 'http://localhost:8080/swagger-ui.html' },
    { label: 'Kafka UI', url: 'http://localhost:8090' },
    { label: 'Eureka Dashboard', url: 'http://localhost:8761' },
    { label: 'API Gateway', url: 'http://localhost:8080' }
  ];

  return (
    <div className="link-grid">
      {links.map(link => (
        <Card key={link.url} hoverable>
          <HomeOutlined className="link-icon" />
          <Title level={4}>{link.label}</Title>
          <a href={link.url} target="_blank" rel="noreferrer">{link.url}</a>
        </Card>
      ))}
    </div>
  );
}
