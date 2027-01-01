"""Show product ratings from Cosmos DB or the matching Gold export."""

import os
from datetime import datetime, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
from azure.core.exceptions import AzureError
from azure.cosmos import CosmosClient
from azure.identity import AzureCliCredential


RATINGS = [1, 2, 3, 4, 5]
LOW_RATING_MAX = 2
ALL_CATEGORIES = "All categories"
PRODUCT_COLUMNS = ["product_id", "category", "secondary_metric"]
GOLD_SAMPLE = Path(__file__).with_name("product-ratings-sample.parquet")
LOW_COLOR = "#be4d37"
MID_COLOR = "#5c51b6"
HIGH_COLOR = "#09786c"
DASHBOARD_STYLE = """
<style>
[data-testid="stMainBlockContainer"] {
    max-width: 80rem;
    padding-top: 3.5rem;
    padding-bottom: 2rem;
}
[data-testid="stSidebar"] {
    background: #eef4f7;
    border-right: 1px solid #dce7ed;
}
[data-testid="stSidebar"] [data-testid="stSidebarContent"] {
    color: #193649;
}
[data-testid="stSidebar"] h2 {
    color: #18344d;
    font-size: 1.25rem;
}
.st-key-dashboard-filters [data-testid="stWidgetLabel"] p {
    font-weight: 650;
}
.st-key-dashboard-heading {
    background: radial-gradient(ellipse at 88% 10%, #007e78 0%, transparent 57%),
                linear-gradient(115deg, #191e43 0%, #323277 57%, #0b605e 100%);
    border-radius: 1.15rem;
    padding: 1rem clamp(1rem, 3vw, 1.7rem);
    gap: 0.1rem;
}
.st-key-dashboard-heading [data-testid="stHeading"] {
    border-left: 3px solid #75e4cd;
    padding-left: 0.75rem;
}
.st-key-dashboard-heading h1 {
    color: #fff;
    font-size: clamp(1.85rem, 4vw, 2.55rem);
    letter-spacing: -0.043em;
    padding: 0;
}
:is(.st-key-products-in-view, .st-key-average-rating, .st-key-low-ratings) {
    gap: 0.28rem;
    border-top-width: 4px;
    border-radius: 0.95rem;
}
:is(.st-key-products-in-view, .st-key-average-rating, .st-key-low-ratings)
[data-testid="stMetricValue"] {
    font-variant-numeric: tabular-nums;
    font-size: clamp(1.65rem, 3vw, 2.25rem);
    letter-spacing: -0.035em;
}
:is(.st-key-products-in-view, .st-key-average-rating, .st-key-low-ratings)
[data-testid="stMetricLabel"] p {
    font-weight: 650;
}
.st-key-products-in-view {
    background: linear-gradient(140deg, rgb(34 164 139 / 17%), rgb(34 164 139 / 5%));
    border-top-color: #0e8b77;
}
.st-key-average-rating {
    background: linear-gradient(140deg, rgb(120 98 218 / 19%), rgb(120 98 218 / 5%));
    border-top-color: #7058c7;
}
.st-key-low-ratings {
    background: linear-gradient(140deg, rgb(230 120 92 / 21%), rgb(230 120 92 / 6%));
    border-top-color: #be4d37;
}
:is(.st-key-review-list, .st-key-rating-distribution, .st-key-category-comparison) h3 {
    font-size: 1.2rem;
    padding: 0;
}
:is(.st-key-rating-distribution, .st-key-review-list, .st-key-category-comparison) {
    border-radius: 0.9rem;
}
.satisfaction-key {
    display: flex;
    flex-wrap: wrap;
    gap: 0.35rem;
    padding: 0;
    margin: 0;
    list-style: none;
}
.satisfaction-key li {
    border-radius: 0.4rem;
    font-size: 0.78rem;
    font-weight: 600;
    padding: 0.2rem 0.48rem;
}
.satisfaction-key-low { background: #fae4df; color: #8a3023; }
.satisfaction-key-mid { background: #ece6fb; color: #49378e; }
.satisfaction-key-high { background: #dcf3ee; color: #095b51; }
.st-key-review-list [data-testid="stTable"] table {
    font-variant-numeric: tabular-nums;
}
.st-key-review-list [data-testid="stTable"] :is(th, td) {
    padding-block: 0.22rem;
}
.st-key-review-list [data-testid="stTable"] th {
    background-color: rgb(120 98 218 / 10%);
}
.st-key-review-list [data-testid="stTable"] tbody tr:nth-child(even) {
    background-color: rgb(120 98 218 / 5%);
}
.st-key-review-list [data-testid="stTable"] td:last-child {
    font-weight: 650;
}
</style>
"""
RATING_KEY = """
<ul class="satisfaction-key" aria-label="Satisfaction rating key">
    <li class="satisfaction-key-low">1–2 Low</li>
    <li class="satisfaction-key-mid">3 Middle</li>
    <li class="satisfaction-key-high">4–5 High</li>
</ul>
"""


@st.cache_data(ttl=300, max_entries=4, show_spinner="Reading products from Cosmos DB…")
def load_products(endpoint, database_name, container_name):
    query = "SELECT c.product_id, c.category, c.secondary_metric FROM c"
    with AzureCliCredential() as credential, CosmosClient(endpoint, credential=credential) as client:
        container = client.get_database_client(database_name).get_container_client(container_name)
        products = list(container.query_items(query=query, enable_cross_partition_query=True))

    frame = checked_ratings(pd.DataFrame.from_records(products, columns=PRODUCT_COLUMNS))
    loaded_at = datetime.now(timezone.utc)
    print(f"Cosmos read completed at {loaded_at.isoformat()} | {len(frame)} products", flush=True)
    return frame, loaded_at


def checked_ratings(frame):
    if frame.isna().any().any() or not frame["secondary_metric"].isin(RATINGS).all():
        raise ValueError("Each product needs an ID, a category and a satisfaction rating from 1 to 5.")
    return frame.astype({"product_id": "string", "category": "string", "secondary_metric": "int64"})


@st.cache_data(show_spinner="Reading the saved Gold sample…")
def load_gold_sample(path):
    return checked_ratings(pd.read_parquet(path, columns=PRODUCT_COLUMNS))


def distribution_chart(ratings):
    counts = ratings.value_counts().reindex(RATINGS, fill_value=0)
    frequencies = pd.DataFrame({
        "rating": RATINGS,
        "score": [f"{rating} / 5" for rating in RATINGS],
        "products": counts.to_list(),
        "share": (counts / len(ratings)).to_list(),
    })
    frequencies["label"] = [
        f"{count:,}  ({share:.1%})"
        for count, share in zip(frequencies["products"], frequencies["share"], strict=True)
    ]
    base = alt.Chart(frequencies).encode(
        x=alt.X("products:Q", title="Products", axis=alt.Axis(tickCount=5, tickMinStep=1),
                scale=alt.Scale(domain=[0, max(2, int(counts.max() * 1.46) + 1)], nice=False)),
        y=alt.Y("score:O", sort=frequencies["score"].to_list(), title="Rating",
                axis=alt.Axis(domain=False, ticks=False)),
    )
    rating_color = (
        alt.when(alt.datum.rating <= LOW_RATING_MAX).then(alt.value(LOW_COLOR))
        .when(alt.datum.rating == 3).then(alt.value(MID_COLOR))
        .otherwise(alt.value(HIGH_COLOR))
    )
    bars = base.mark_bar(size=18, cornerRadiusEnd=4).encode(
        color=rating_color,
        tooltip=[
            alt.Tooltip("score:O", title="Satisfaction rating"),
            alt.Tooltip("products:Q", title="Products", format=",d"),
            alt.Tooltip("share:Q", title="Share of products in view", format=".1%"),
        ],
    )
    labels = base.mark_text(align="left", dx=7, fontSize=12, fontWeight=600).encode(
        text="label:N",
    )
    return (bars + labels).properties(
        height=202, description="Product count and share for each satisfaction rating from one to five."
    ).configure_view(stroke=None)


def compare_categories(products):
    comparison = (
        products.assign(low_rating=products["secondary_metric"].le(LOW_RATING_MAX))
        .groupby("category", as_index=False)
        .agg(product_count=("product_id", "size"), low_count=("low_rating", "sum"))
    )
    comparison["low_percent"] = 100 * comparison["low_count"] / comparison["product_count"]
    return comparison.sort_values(["low_percent", "category"], ascending=[False, True])


def low_ratings_chart(products, selected_categories):
    comparison = compare_categories(products)
    comparison["share"] = comparison["low_percent"] / 100
    comparison["label"] = comparison["share"].map("{:.1%}".format)
    comparison["in_view"] = comparison["category"].isin(selected_categories or comparison["category"].tolist())
    base = alt.Chart(comparison).encode(
        x=alt.X("share:Q", title="Share of products", axis=alt.Axis(format=".0%", tickCount=5),
                scale=alt.Scale(domain=[0, max(0.55, comparison["share"].max() * 1.24)], nice=False)),
        y=alt.Y("category:N", sort=comparison["category"].to_list(), title=None,
                axis=alt.Axis(domain=False, ticks=False)),
    )
    bars = base.mark_bar(size=18, cornerRadiusEnd=4).encode(
        color=alt.when(alt.datum.in_view).then(alt.value(HIGH_COLOR)).otherwise(alt.value("#adc1c9")),
        tooltip=[
            alt.Tooltip("category:N", title="Category"),
            alt.Tooltip("low_count:Q", title="Rated 1 or 2", format=",d"),
            alt.Tooltip("product_count:Q", title="Products", format=",d"),
            alt.Tooltip("share:Q", title="Share rated 1 or 2", format=".1%"),
        ],
    )
    labels = base.mark_text(align="left", dx=7, fontSize=12, fontWeight=600).encode(text="label:N")
    return (bars + labels).properties(
        height=202, description="Percentage rated one or two in each category across the full sample."
    ).configure_view(stroke=None)


def main():
    st.set_page_config(page_title="Product ratings", layout="wide", initial_sidebar_state="expanded")
    st.html(DASHBOARD_STYLE)
    with st.container(key="dashboard-heading"):
        st.title("Product ratings")

    endpoint = os.environ.get("COSMOS_ENDPOINT")
    database = os.environ.get("COSMOS_DATABASE", "globalmart")
    container = os.environ.get("COSMOS_CONTAINER", "products")
    try:
        if endpoint:
            products, loaded_at = load_products(endpoint, database, container)
        else:
            products = load_gold_sample(GOLD_SAMPLE)
    except AzureError as error:
        print(f"Cosmos read failed: {type(error).__name__}", flush=True)
        st.error("Cosmos DB could not be read. Sign in with Azure CLI and reload, "
                 "or start without COSMOS_ENDPOINT to open the saved Gold sample.")
        st.stop()
    except FileNotFoundError:
        st.error("The saved sample is missing. Place product-ratings-sample.parquet next to app.py, "
                 "or set COSMOS_ENDPOINT to read from Azure.")
        st.stop()
    except ValueError as error:
        st.error(str(error))
        st.stop()

    if products.empty:
        st.info("There are no products in the selected data source.")
        st.stop()

    categories = sorted(products["category"].unique())
    with st.sidebar.container(key="dashboard-filters"):
        st.header("Filters")
        selected_categories = st.multiselect("Product category", categories, placeholder=ALL_CATEGORIES,
                                             key="product_categories")
        selected_ratings = st.multiselect("Satisfaction rating", RATINGS, placeholder="All ratings",
                                          format_func=lambda rating: f"{rating} / 5", key="ratings_filter")
        st.caption("Leave a filter empty to include all values.")
        st.button("Reset filters", width="stretch", disabled=not (selected_categories or selected_ratings),
                  on_click=st.session_state.update, kwargs={"product_categories": [], "ratings_filter": []})
        if endpoint:
            st.button("Refresh data", width="stretch", help="Fetch the latest product sample from Cosmos DB.",
                      on_click=load_products.clear, args=(endpoint, database, container))
            st.caption(f"Cosmos DB · Updated {loaded_at:%Y-%m-%d %H:%M:%S} UTC")
        else:
            st.caption("Data source: Saved Gold sample (Parquet)")

    selected = products
    if selected_categories:
        selected = selected.loc[selected["category"].isin(selected_categories)]
    if selected_ratings:
        selected = selected.loc[selected["secondary_metric"].isin(selected_ratings)]
    if selected.empty:
        st.info("No products match these filters. Change the selection or choose Reset filters.")
        return

    ratings = selected["secondary_metric"]
    product_count = len(ratings)
    low_count = int(ratings.le(LOW_RATING_MAX).sum())
    sample_share = products["secondary_metric"].le(LOW_RATING_MAX).mean()

    population, average, low_ratings = st.columns(3, gap="medium")
    with population.container(border=True, key="products-in-view"):
        st.metric("Products", f"{product_count:,}")
        scope = f"Of {len(products):,} sampled products" if selected_categories or selected_ratings else (
            f"Across {len(categories)} categories"
        )
        st.caption(scope)
    with average.container(border=True, key="average-rating"):
        st.metric("Average rating", f"{ratings.mean():.2f} / 5")
        st.caption("1 is lowest, 5 is highest")
    with low_ratings.container(border=True, key="low-ratings"):
        low_share = low_count / product_count
        st.metric("Rated 1 or 2", f"{low_share:.1%}")
        st.caption(f"{low_count:,} of {product_count:,} products")
        if selected_categories and not selected_ratings:
            difference = round((low_share - sample_share) * 100, 1)
            if difference:
                direction = "above" if difference > 0 else "below"
                st.caption(f"{abs(difference):.1f} percentage points {direction} overall")
            else:
                st.caption(f"Matches the overall rate of {sample_share:.1%}")

    distribution, comparison = st.columns(2, gap="medium")
    with distribution.container(border=True, key="rating-distribution"):
        st.subheader("Rating distribution")
        st.html(RATING_KEY)
        st.altair_chart(distribution_chart(ratings), width="stretch")
    with comparison.container(border=True, key="category-comparison"):
        st.subheader("Low ratings by category")
        st.caption(f"Full sample · {sample_share:.1%} rated 1 or 2 overall")
        st.altair_chart(low_ratings_chart(products, selected_categories), width="stretch")

    with st.container(border=True, key="review-list"):
        st.subheader("Lowest-rated products")
        lowest = selected.sort_values(["secondary_metric", "product_id"]).head(10).rename(columns={
            "product_id": "Product ID", "category": "Category", "secondary_metric": "Rating / 5",
        })
        st.table(lowest, hide_index=True)


if __name__ == "__main__":
    main()
