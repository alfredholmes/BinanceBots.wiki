### Introduction

In this Wiki page we look at using the Binance Bots framework to save LOB data. The framework listens to the WebSocket streams of both the orderbook and the trade streams and so with this we can infer aggregated trading data; namely when limit orders are placed, cancelled and matched with market orders.

### Writing the Script

We'll create a file in `examples` called `save_lob_data_tutorial.py` and we'll need to import the `OrderBookManager` class as well as the python `csv` module to save the data.

```python
from binancebots.orderbooks import OrderBookManager
import csv

