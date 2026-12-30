"""Brand colors are scoped to a single report and never change financial data."""

import re
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from bs4 import BeautifulSoup

from app.services.deck import build_model, render
from app.services.deck_data import TEMPLATE, load_series
from app.services.deck_theme import STYLES, brand_directory, contrast, identify, tokens
from app.services.seed_data import COMPANY_REGISTRY


class DeckThemeTest(unittest.TestCase):
    def test_brand_map_and_aliases(self):
        profiles = brand_directory()
        self.assertGreater(len(profiles), 700)
        self.assertEqual({b.style for b in profiles.values()}, STYLES)
        for issuer in COMPANY_REGISTRY.values():
            self.assertTrue(identify(issuer).matched, issuer["name"])
        for names, primary in [
            (["英伟达", "NVDA", "Nvidia Corporation"], "#76B900"),
            (["腾讯", "0700.HK", "腾讯控股"], "#0052D9"),
            (["贵州茅台", "600519", "600519.SH"], "#B41C29"),
            (["谷歌", "GOOG", "GOOGL"], "#4285F4"),
            (["阿里巴巴", "9988.HK", "BABA"], "#FF6A00"),
            (["BRK.B", "BRK-B"], "#000080"),
        ]:
            with self.subTest(names=names):
                styles = {identify(name) for name in names}
                self.assertEqual(len(styles), 1)
                self.assertEqual(styles.pop().primary, primary)

    def test_brand_contrast_and_series_separation(self):
        profiles = list(brand_directory().values())
        profiles.extend(
            identify(name, c)
            for name in ("NVDA", "0700.HK", "600519.SS", "AAPL", "MSFT")
            for c in ("#FFFFFF", "#FFFF00", "#000000", "#789ABC")
        )
        for brand in profiles:
            t = tokens(brand)
            for fg, bg in [
                ("accent", "focus"),
                ("positive", "focus"),
                ("negative", "focus"),
                ("muted", "panel"),
                ("title", "cover"),
                ("flare", "cover"),
                ("caption", "cover"),
                ("title", "glow"),
                ("flare", "glow"),
                ("caption", "glow"),
                ("mint", "ink"),
            ]:
                self.assertGreaterEqual(contrast(t[fg], t[bg]), 4.5, (brand, fg, bg))
            palette = {t[f"series-{i}"] for i in range(6)}
            self.assertEqual(len(palette), 6)
            self.assertTrue(all(contrast(color, "#FFFFFF") >= 3 for color in palette))
            self.assertNotEqual(t["positive"], t["negative"])

    def test_unknown_issuer_and_csv_stay_offline(self):
        with patch(
            "httpx.HTTPTransport.handle_request", side_effect=AssertionError("unexpected HTTP")
        ) as net:
            theme = identify("示例光学半导体公司")
            self.assertEqual(theme.style, "circuit")
            self.assertFalse(theme.matched)
            self.assertEqual(theme, identify(" 示例光学半导体公司 "))
            for issuer in ["示例光学半导体公司", "腾讯控股", "贵州茅台", "NVDA"]:
                data = load_series(issuer, "2025Q4", content=TEMPLATE.encode())
                model = build_model(data)
                self.assertEqual(model["brand"], identify(issuer))
                self.assertEqual(model["source"], "用户导入")
                self.assertEqual(model["company"]["name"], issuer)
                self.assertEqual(model["cur"]["currency"], "CNY")
            net.assert_not_called()

    def test_parallel_exports_and_custom_colors(self):
        data = load_series("苹果", "2025Q4", content=TEMPLATE.encode())

        def render_one(color):
            return BeautifulSoup(render(build_model(data, brand_color=color)), "html.parser")

        colors = ["", "#3d156a", "#FF9900", "#019C45", ""]
        with ThreadPoolExecutor(max_workers=3) as pool:
            htmls = list(pool.map(render_one, colors))
        for color, doc in zip(colors, htmls):
            expected = color.upper() or "#1D1D1F"
            self.assertEqual(doc.main["data-brand"], expected)
            self.assertEqual(doc.main["data-theme"], "custom" if color else "matched")
            self.assertIn("--primary:" + expected, doc.style.string)
            self.assertEqual(doc.main.get_text(), htmls[0].main.get_text())
            self.assertIsNotNone(doc.select_one('svg rect[fill="var(--series-0)"]'))
            self.assertFalse(doc.select("script[src],img[src],link[href]"))
            refs = set(re.findall(r"var\(--([a-z0-9-]+)\)", str(doc)))
            supplied = set(re.findall(r"--([a-z0-9-]+):", doc.style.string))
            self.assertEqual(refs - supplied, set())
        for color in ("blue", "#fff", "url(https://example.org)", "#000000;}", "#GGGGGG"):
            with self.assertRaises(ValueError):
                build_model(data, brand_color=color)
