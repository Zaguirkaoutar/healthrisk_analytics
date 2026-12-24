# -*- coding: utf-8 -*-
"""
Module réservé à NAWAL — Machine Learning (MLlib), GraphX & Structured Streaming.

Ce fichier est volontairement séparé de la partie statistique de Kawtar afin de
faciliter l'intégration finale dans une application Streamlit unique sans conflit.
Voir docs/handoff_nawal.md pour la structure des données préparées par Kawtar.
"""

import streamlit as st


def render_nawal_section() -> None:
    """Affiche l'espace d'intégration prévu pour les résultats de Nawal."""
    st.header("Machine Learning, GraphX & Temps Réel — Espace Nawal")
    st.info(
        "Cette section est prête pour accueillir les modules avancés développés par **Nawal** "
        "à partir du jeu de données nettoyé `data/processed/brfss2023_clean.parquet` fourni par Kawtar."
    )

    col1, col2, col3 = st.columns(3)
    with col1:
        st.markdown("### Spark MLlib")
        st.markdown(
            "- Sélection de la cible (`DIABETES_BIN` ou `CHD_MI_BIN`)\n"
            "- Classification : *Logistic Regression* & *Random Forest*\n"
            "- Évaluation : Précision, Rappel, F1-score, Matrice de confusion\n"
            "- Clustering : *K-Means* sur profils similaires"
        )
    with col2:
        st.markdown("### GraphX (Scala)")
        st.markdown(
            "- Graphe de relations statistiques entre facteurs/catégories\n"
            "- Degrés, communautés / composantes connexes\n"
            "- Documentation de la méthode et de ses limites"
        )
    with col3:
        st.markdown("### Structured Streaming")
        st.markdown(
            "- Flux d'événements **synthétiques** (identifiés comme tels)\n"
            "- Traitement micro-batch / fenêtres glissantes\n"
            "- Indicateurs temps réel actualisés"
        )

    st.divider()
    st.caption(
        "Pour intégrer ses résultats, Nawal remplace simplement le contenu de la fonction "
        "`render_nawal_section()` dans `dashboard/nawal_section.py`."
    )
