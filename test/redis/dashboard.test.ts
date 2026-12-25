import { dashboard } from '../contract/dashboard';
import { on } from '../support/brokers';

on('redis', dashboard);
