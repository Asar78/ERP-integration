package com.example.erpnext_simple_integration.entity;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;

@Entity
public class SalesOrderRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String orderName;      // e.g., SAL-ORD-2026-00001
    private String customer;
    private String deliveryDate;
    private double totalQty;
    private String company;

    public SalesOrderRecord() {}

    public SalesOrderRecord(String orderName, String customer, String deliveryDate, double totalQty, String company) {
        this.orderName = orderName;
        this.customer = customer;
        this.deliveryDate = deliveryDate;
        this.totalQty = totalQty;
        this.company = company;
    }

    // getters & setters (all required)
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getOrderName() { return orderName; }
    public void setOrderName(String orderName) { this.orderName = orderName; }
    public String getCustomer() { return customer; }
    public void setCustomer(String customer) { this.customer = customer; }
    public String getDeliveryDate() { return deliveryDate; }
    public void setDeliveryDate(String deliveryDate) { this.deliveryDate = deliveryDate; }
    public double getTotalQty() { return totalQty; }
    public void setTotalQty(double totalQty) { this.totalQty = totalQty; }
    public String getCompany() { return company; }
    public void setCompany(String company) { this.company = company; }
}