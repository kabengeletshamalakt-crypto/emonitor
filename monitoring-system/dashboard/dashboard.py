"""
Streamlit Dashboard - Real-Time Monitoring
==========================================
Polls TSDB-Read for metrics visualization.

Architecture:
    Dashboard -> HTTP GET -> TSDB-Read
    
Features:
- Real-time metrics display
- Time series charts
- Host/Category filtering
- Aggregation support
"""

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import requests
from datetime import datetime, timedelta
import time
import logging
from typing import Dict, List, Any, Optional
from dataclasses import dataclass

# =============================================================================
# CONFIGURATION
# =============================================================================

@dataclass
class DashboardConfig:
    """Dashboard configuration."""
    tsdb_read_url: str = "http://localhost:8001"
    refresh_interval: int = 5  # seconds
    history_minutes: int = 30  # minutes of history to show
    timeout: float = 5.0
    
    @classmethod
    def from_env(cls) -> 'DashboardConfig':
        import os
        return cls(
            tsdb_read_url=os.getenv("TSDB_READ_URL", cls.tsdb_read_url),
            refresh_interval=int(os.getenv("REFRESH_INTERVAL", cls.refresh_interval)),
            history_minutes=int(os.getenv("HISTORY_MINUTES", cls.history_minutes)),
        )


# =============================================================================
# TSDB CLIENT
# =============================================================================

class TSDBClient:
    """HTTP client for TSDB-Read."""
    
    def __init__(self, config: DashboardConfig):
        self.config = config
        self.session = requests.Session()
        self.session.headers.update({
            'Accept': 'application/json',
        })
    
    def health_check(self) -> bool:
        """Check TSDB health."""
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/health",
                timeout=2.0
            )
            return response.status_code == 200
        except:
            return False
    
    def get_latest(self) -> Dict[str, Any]:
        """Get latest metrics."""
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/query/latest",
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            st.error(f"Failed to get latest metrics: {e}")
            return {"timestamp": 0, "points": []}
    
    def get_hosts(self) -> List[str]:
        """Get list of hosts."""
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/meta/hosts",
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json().get("hosts", [])
        except:
            return []
    
    def get_categories(self) -> List[str]:
        """Get list of categories."""
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/meta/categories",
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json().get("categories", [])
        except:
            return []
    
    def query_by_host(
        self,
        hostname: str,
        start: Optional[int] = None,
        end: Optional[int] = None,
        fields: Optional[List[str]] = None,
        agg: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Query metrics by host."""
        params = {}
        if start is not None:
            params['start'] = start
        if end is not None:
            params['end'] = end
        if fields:
            params['fields'] = ','.join(fields)
        if agg:
            params['agg'] = agg
        
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/query/host/{hostname}",
                params=params,
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            st.error(f"Query failed: {e}")
            return {"hostname": hostname, "series": []}
    
    def query_by_category(
        self,
        category: str,
        start: Optional[int] = None,
        end: Optional[int] = None,
        hostname: Optional[str] = None,
        fields: Optional[List[str]] = None,
        agg: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Query metrics by category."""
        params = {}
        if start is not None:
            params['start'] = start
        if end is not None:
            params['end'] = end
        if hostname:
            params['hostname'] = hostname
        if fields:
            params['fields'] = ','.join(fields)
        if agg:
            params['agg'] = agg
        
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/query/category/{category}",
                params=params,
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json()
        except Exception as e:
            st.error(f"Query failed: {e}")
            return {"category": category, "hosts": []}
    
    def query_range(
        self,
        start: int,
        end: int,
        hostname: Optional[str] = None,
        category: Optional[str] = None,
        fields: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Query metrics by time range."""
        params = {'start': start, 'end': end}
        if hostname:
            params['hostname'] = hostname
        if category:
            params['category'] = category
        if fields:
            params['fields'] = ','.join(fields)
        
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/query/range",
                params=params,
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json().get("points", [])
        except Exception as e:
            st.error(f"Query failed: {e}")
            return []
    
    def get_stats(self) -> Dict[str, Any]:
        """Get TSDB stats."""
        try:
            response = self.session.get(
                f"{self.config.tsdb_read_url}/api/v1/stats",
                timeout=self.config.timeout
            )
            response.raise_for_status()
            return response.json()
        except:
            return {}


# =============================================================================
# DASHBOARD
# =============================================================================

def create_dashboard():
    """Create the Streamlit dashboard."""
    
    st.set_page_config(
        page_title="Monitoring Dashboard",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded"
    )
    
    # Configuration
    config = DashboardConfig.from_env()
    client = TSDBClient(config)
    
    # Sidebar
    st.sidebar.title("📊 Monitoring Dashboard")
    st.sidebar.markdown("---")
    
    # Auto-refresh
    auto_refresh = st.sidebar.checkbox("Auto Refresh", value=True)
    if auto_refresh:
        refresh_interval = st.sidebar.slider(
            "Refresh Interval (sec)",
            min_value=1,
            max_value=30,
            value=config.refresh_interval
        )
    
    # Filters
    st.sidebar.markdown("### Filters")
    
    # Get hosts and categories
    hosts = client.get_hosts()
    categories = client.get_categories()
    
    selected_host = st.sidebar.selectbox(
        "Host",
        options=["All"] + hosts,
        index=0
    )
    
    selected_category = st.sidebar.selectbox(
        "Category",
        options=["All"] + categories,
        index=0
    )
    
    # Time range
    st.sidebar.markdown("### Time Range")
    history_minutes = st.sidebar.slider(
        "History (minutes)",
        min_value=5,
        max_value=120,
        value=config.history_minutes
    )
    
    # Aggregation
    st.sidebar.markdown("### Aggregation")
    aggregation = st.sidebar.selectbox(
        "Aggregation",
        options=["None", "mean", "max", "min", "sum"],
        index=0
    )
    
    # Health check
    st.sidebar.markdown("---")
    if client.health_check():
        st.sidebar.success("✅ TSDB-Read: Healthy")
    else:
        st.sidebar.error("❌ TSDB-Read: Unavailable")
    
    # Stats
    stats = client.get_stats()
    if stats:
        st.sidebar.markdown("### TSDB Stats")
        st.sidebar.metric("Total Points", stats.get("store_size", 0))
        st.sidebar.metric("Hosts", stats.get("distinct_hosts", 0))
        st.sidebar.metric("Categories", stats.get("distinct_categories", 0))
    
    # Main content
    st.title("📊 System Metrics Overview")
    
    # Calculate time range
    now = int(time.time())
    start_time = now - (history_minutes * 60)
    
    # Refresh placeholder
    refresh_placeholder = st.empty()
    
    def render_content():
        with refresh_placeholder.container():
            # Row 1: Latest Metrics
            st.markdown("### 📈 Latest Metrics")
            
            latest = client.get_latest()
            
            if latest.get("points"):
                # Create metric cards
                cols = st.columns(min(len(latest["points"]), 4))
                
                for i, point in enumerate(latest["points"][:4]):
                    with cols[i]:
                        st.markdown(f"**{point['hostname']}**")
                        st.caption(f"{point['category']}")
                        
                        metrics = point.get("metrics", {})
                        for metric, value in list(metrics.items())[:3]:
                            st.metric(
                                metric.upper(),
                                f"{value:.2f}" if isinstance(value, float) else str(value)
                            )
            else:
                st.info("No recent metrics available")
            
            st.markdown("---")
            
            # Row 2: Time Series Charts
            st.markdown("### 📉 Time Series")
            
            # Query time series data
            if selected_host != "All":
                ts_data = client.query_by_host(
                    hostname=selected_host,
                    start=start_time,
                    end=now,
                    agg=aggregation if aggregation != "None" else None
                )
                series_data = ts_data.get("series", [])
                
                if series_data:
                    # Convert to DataFrame
                    df = pd.DataFrame([
                        {
                            "timestamp": s["timestamp"],
                            **s.get("metrics", {})
                        }
                        for s in series_data
                    ])
                    
                    if not df.empty:
                        df["datetime"] = pd.to_datetime(df["timestamp"], unit='s')
                        
                        # Create plot
                        fig = go.Figure()
                        
                        for col in df.columns:
                            if col not in ["timestamp", "datetime"]:
                                fig.add_trace(go.Scatter(
                                    x=df["datetime"],
                                    y=df[col],
                                    mode='lines+markers',
                                    name=col,
                                    hovertemplate='%{y:.2f}<extra></extra>'
                                ))
                        
                        fig.update_layout(
                            title=f"Metrics for {selected_host}",
                            xaxis_title="Time",
                            yaxis_title="Value",
                            hovermode='x unified',
                            height=400
                        )
                        
                        st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info(f"No data for host: {selected_host}")
            
            elif selected_category != "All":
                ts_data = client.query_by_category(
                    category=selected_category,
                    start=start_time,
                    end=now,
                    agg=aggregation if aggregation != "None" else None
                )
                
                hosts_data = ts_data.get("hosts", [])
                
                if hosts_data:
                    fig = make_subplots(
                        rows=len(hosts_data),
                        cols=1,
                        subplot_titles=[h["hostname"] for h in hosts_data]
                    )
                    
                    for i, host_data in enumerate(hosts_data):
                        series = host_data.get("series", [])
                        if series:
                            df = pd.DataFrame([
                                {
                                    "timestamp": s["timestamp"],
                                    **s.get("metrics", {})
                                }
                                for s in series
                            ])
                            
                            if not df.empty:
                                df["datetime"] = pd.to_datetime(df["timestamp"], unit='s')
                                
                                for col in df.columns:
                                    if col not in ["timestamp", "datetime"]:
                                        fig.add_trace(
                                            go.Scatter(
                                                x=df["datetime"],
                                                y=df[col],
                                                mode='lines',
                                                name=f"{host_data['hostname']}_{col}",
                                                showlegend=(i == 0)
                                            ),
                                            row=i+1, col=1
                                        )
                    
                    fig.update_layout(
                        title=f"Metrics for category: {selected_category}",
                        height=300 * max(len(hosts_data), 1),
                        hovermode='x unified'
                    )
                    
                    st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info(f"No data for category: {selected_category}")
            
            else:
                # Show all data
                all_data = client.query_range(
                    start=start_time,
                    end=now,
                    agg=aggregation if aggregation != "None" else None
                )
                
                if all_data:
                    df = pd.DataFrame([
                        {
                            "hostname": p.get("hostname"),
                            "category": p.get("category"),
                            "timestamp": p["timestamp"],
                            **p.get("metrics", {})
                        }
                        for p in all_data
                    ])
                    
                    if not df.empty:
                        df["datetime"] = pd.to_datetime(df["timestamp"], unit='s')
                        
                        # Group by hostname for chart
                        fig = go.Figure()
                        
                        for hostname in df["hostname"].unique()[:5]:  # Limit to 5 hosts
                            host_df = df[df["hostname"] == hostname]
                            
                            # Get first numeric metric
                            for col in host_df.columns:
                                if col not in ["hostname", "category", "timestamp", "datetime"]:
                                    if pd.api.types.is_numeric_dtype(host_df[col]):
                                        fig.add_trace(go.Scatter(
                                            x=host_df["datetime"],
                                            y=host_df[col],
                                            mode='lines',
                                            name=f"{hostname}_{col}",
                                            hovertemplate='%{y:.2f}<extra></extra>'
                                        ))
                                        break
                        
                        fig.update_layout(
                            title="All Hosts Overview",
                            xaxis_title="Time",
                            yaxis_title="Value",
                            hovermode='x unified',
                            height=400
                        )
                        
                        st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info("No data available")
            
            st.markdown("---")
            
            # Row 3: Data Table
            st.markdown("### 📋 Raw Data")
            
            if selected_host != "All":
                ts_data = client.query_by_host(
                    hostname=selected_host,
                    start=start_time,
                    end=now,
                )
                series_data = ts_data.get("series", [])
            elif selected_category != "All":
                ts_data = client.query_by_category(
                    category=selected_category,
                    start=start_time,
                    end=now,
                )
                # Flatten for table
                series_data = []
                for host in ts_data.get("hosts", []):
                    for s in host.get("series", []):
                        s["hostname"] = host["hostname"]
                        series_data.append(s)
            else:
                all_data = client.query_range(start=start_time, end=now)
                series_data = all_data
            
            if series_data:
                df = pd.DataFrame(series_data)
                if "metrics" in df.columns:
                    # Expand metrics column
                    metrics_df = pd.json_normalize(df["metrics"])
                    df = pd.concat([df.drop("metrics", axis=1), metrics_df], axis=1)
                
                st.dataframe(
                    df.head(100),
                    use_container_width=True,
                    hide_index=True
                )
            else:
                st.info("No data to display")
            
            # Last update timestamp
            st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Initial render
    render_content()
    
    # Auto-refresh loop
    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()


# =============================================================================
# MAIN
# =============================================================================

if __name__ == "__main__":
    create_dashboard()